//! The coordinator: node registry, job queue, scheduler and gRPC server.
//!
//! Security (M4): all traffic is TLS (private cluster CA). The CLI authenticates with
//! an admin token, new workers with an expiring join token that they exchange for a
//! long random node secret. Only SHA-256 hashes of secrets are stored.
//!
//! Durability (M4): the working state lives in memory and every change is written
//! through to SQLite, so a restart or crash loses nothing.
//!
//! Scheduling (M3): strict Round Robin over ALIVE nodes. A background tick (500 ms)
//! detects dead nodes: queued jobs are re-assigned, running jobs become LOST or, with
//! --retry, are re-queued once.

mod certs;
mod db;
mod model;

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use sha2::{Digest, Sha256};
use symbion_core::archive::{safe_rel, MAX_BLOB_BYTES};
use symbion_core::proto::symbion_server::{Symbion, SymbionServer};
use symbion_core::proto::upload_blob_request::Part;
use symbion_core::proto::*;
use symbion_core::security::{ct_eq, encode_join_code, is_blob_id, random_hex, sha256_hex};
use symbion_core::{
    DEAD_AFTER_SECS, DEFAULT_JOB_TIMEOUT_SECS, HEARTBEAT_INTERVAL_SECS, MAX_JOB_TIMEOUT_SECS,
    MAX_OUTPUT_BYTES,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Identity, ServerTlsConfig};
use tonic::{Request, Response, Status};

use db::Db;
use model::{id_num, now_ms, Job, JoinToken, Node};

/// Max total attempts for a --retry job (first run + one retry).
const MAX_ATTEMPTS: u32 = 2;
/// How long after cancelling a running job we keep telling its node to kill it.
const CANCEL_REMINDER_MS: u64 = 30_000;
/// Join code printed at startup: valid this long, usable this many times.
const STARTUP_JOIN_TTL_SECS: u64 = 3600;
const STARTUP_JOIN_USES: u32 = 10;
/// Unreferenced uploads are deleted after this long.
const BLOB_GRACE_SECS: u64 = 3600;
const BLOB_CHUNK: usize = 256 * 1024;

struct State {
    nodes: HashMap<String, Node>,
    jobs: HashMap<String, Job>,
    /// Jobs not yet assigned to any node (e.g. no node is alive).
    pending: VecDeque<String>,
    /// Round Robin position: the node that received the previous job.
    last_assigned: Option<String>,
    join_tokens: HashMap<String, JoinToken>,
    next_node: u64,
    next_job: u64,
    db: Db,
    dirty_nodes: HashSet<String>,
    dirty_jobs: HashSet<String>,
    dirty_tokens: HashSet<String>,
}

impl State {
    /// Rebuild the in-memory state from the database.
    fn load(db: Db) -> Result<State> {
        let mut nodes = db.load_nodes()?;
        let join_tokens = db.load_tokens()?;
        let mut rows = db.load_jobs()?;
        rows.sort_by_key(|(id, _)| id_num(id));

        let next_node = nodes.keys().map(|i| id_num(i)).max().unwrap_or(0) + 1;
        let next_job = rows.iter().map(|(i, _)| id_num(i)).max().unwrap_or(0) + 1;

        let mut st = State {
            nodes: HashMap::new(),
            jobs: HashMap::new(),
            pending: VecDeque::new(),
            last_assigned: None,
            join_tokens,
            next_node,
            next_job,
            db,
            dirty_nodes: HashSet::new(),
            dirty_jobs: HashSet::new(),
            dirty_tokens: HashSet::new(),
        };
        let (mut queued, mut running) = (0, 0);
        for (id, mut job) in rows {
            match job.state {
                JobState::Queued => {
                    queued += 1;
                    st.pending.push_back(id.clone());
                }
                JobState::Assigned => {
                    match nodes.get_mut(&job.node_id).filter(|n| !n.revoked) {
                        Some(n) => n.assigned.push_back(id.clone()),
                        None => {
                            job.state = JobState::Queued;
                            job.node_id.clear();
                            st.pending.push_back(id.clone());
                            st.dirty_jobs.insert(id.clone());
                        }
                    }
                    queued += 1;
                }
                JobState::Running => running += 1,
                _ => {}
            }
            st.jobs.insert(id, job);
        }
        tracing::info!(
            nodes = nodes.len(), jobs = st.jobs.len(), queued, running,
            "state restored from the database"
        );
        st.nodes = nodes;
        st.flush();
        Ok(st)
    }

    /// Write every changed row to SQLite (one transaction).
    fn flush(&mut self) {
        if self.dirty_nodes.is_empty() && self.dirty_jobs.is_empty() && self.dirty_tokens.is_empty()
        {
            return;
        }
        self.db.begin();
        for id in self.dirty_nodes.drain() {
            if let Some(n) = self.nodes.get(&id) {
                if let Err(e) = self.db.save_node(&id, n) {
                    tracing::error!("database write failed for {id}: {e}");
                }
            }
        }
        for id in self.dirty_jobs.drain() {
            if let Some(j) = self.jobs.get(&id) {
                if let Err(e) = self.db.save_job(&id, j) {
                    tracing::error!("database write failed for {id}: {e}");
                }
            }
        }
        for h in self.dirty_tokens.drain() {
            if let Some(t) = self.join_tokens.get(&h) {
                if let Err(e) = self.db.save_token(&h, t) {
                    tracing::error!("database write failed for a join token: {e}");
                }
            }
        }
        self.db.commit();
    }
}

#[derive(Clone)]
pub struct Coordinator {
    admin_token: Arc<String>,
    state: Arc<Mutex<State>>,
    blob_dir: Arc<PathBuf>,
}

impl Coordinator {
    fn check_admin(&self, t: &str) -> Result<(), Status> {
        if ct_eq(t, &self.admin_token) {
            Ok(())
        } else {
            Err(Status::unauthenticated("invalid admin token"))
        }
    }
}

/// Remove stored blobs that no job refers to (and half-finished uploads), once they
/// are older than the grace period.
fn gc_blobs(coord: &Coordinator) {
    let referenced: HashSet<String> = {
        let st = coord.state.lock().unwrap();
        st.jobs
            .values()
            .flat_map(|j| [j.input_blob.clone(), j.output_blob.clone()])
            .filter(|b| !b.is_empty())
            .collect()
    };
    let Ok(dir) = std::fs::read_dir(&*coord.blob_dir) else { return };
    let mut removed = 0;
    for e in dir.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map_or(false, |age| age.as_secs() > BLOB_GRACE_SECS);
        if old && (name.starts_with("tmp-") || !referenced.contains(&name)) {
            if std::fs::remove_file(e.path()).is_ok() {
                removed += 1;
            }
        }
    }
    if removed > 0 {
        tracing::info!(removed, "cleaned up unused uploaded files");
    }
}

fn tail(s: &str, offset: u64) -> String {
    let mut o = (offset as usize).min(s.len());
    while !s.is_char_boundary(o) {
        o += 1;
    }
    s[o..].to_string()
}

fn auth_node(st: &State, node_id: &str, secret: &str) -> Result<(), Status> {
    match st.nodes.get(node_id) {
        Some(n) if !n.revoked && ct_eq(&sha256_hex(secret), &n.secret_hash) => Ok(()),
        _ => Err(Status::unauthenticated(
            "node credentials rejected (unknown node, wrong secret, or revoked)",
        )),
    }
}

// ---------------------------------------------------------------- scheduler

/// Round Robin: the next ALIVE node (sorted by id) after the one that got the last job.
fn next_alive_after(st: &State) -> Option<String> {
    let mut alive: Vec<&String> =
        st.nodes.iter().filter(|(_, n)| n.is_alive()).map(|(id, _)| id).collect();
    if alive.is_empty() {
        return None;
    }
    alive.sort();
    let pick = match &st.last_assigned {
        Some(last) => alive
            .iter()
            .find(|id| id.as_str() > last.as_str())
            .copied()
            .unwrap_or(alive[0]),
        None => alive[0],
    };
    Some(pick.clone())
}

fn assign_pending(st: &mut State) {
    while !st.pending.is_empty() {
        let Some(node_id) = next_alive_after(st) else { break };
        let job_id = st.pending.pop_front().expect("checked non-empty");
        if let Some(j) = st.jobs.get_mut(&job_id) {
            j.state = JobState::Assigned;
            j.node_id = node_id.clone();
        }
        if let Some(n) = st.nodes.get_mut(&node_id) {
            n.assigned.push_back(job_id.clone());
        }
        st.dirty_jobs.insert(job_id.clone());
        st.last_assigned = Some(node_id.clone());
        tracing::info!(%job_id, %node_id, "job assigned (round robin)");
    }
}

/// Deal with jobs that were on nodes that stopped sending heartbeats (or were revoked).
fn reap_dead(st: &mut State) {
    let dead: Vec<String> =
        st.nodes.iter().filter(|(_, n)| !n.is_alive()).map(|(id, _)| id.clone()).collect();

    for node_id in dead {
        // 1. Jobs only queued on the node never started: safe to reschedule elsewhere.
        let queued: Vec<String> = match st.nodes.get_mut(&node_id) {
            Some(n) => n.assigned.drain(..).collect(),
            None => continue,
        };
        for job_id in queued.into_iter().rev() {
            if let Some(j) = st.jobs.get_mut(&job_id) {
                j.state = JobState::Queued;
                j.node_id.clear();
            }
            st.dirty_jobs.insert(job_id.clone());
            tracing::warn!(%job_id, %node_id, "node unavailable before starting job; rescheduling");
            st.pending.push_front(job_id);
        }

        // 2. Jobs that were running there: LOST, or retried once if --retry.
        let running: Vec<String> = st
            .jobs
            .iter()
            .filter(|(_, j)| j.state == JobState::Running && j.node_id == node_id)
            .map(|(id, _)| id.clone())
            .collect();
        for job_id in running {
            let Some(j) = st.jobs.get_mut(&job_id) else { continue };
            if j.retry && j.attempts < MAX_ATTEMPTS {
                j.attempts += 1;
                j.state = JobState::Queued;
                j.node_id.clear();
                j.started_ms = None;
                j.stdout.clear();
                j.stderr.clear();
                j.output_blob.clear();
                tracing::warn!(%job_id, %node_id, attempt = j.attempts, "node died; retrying job");
                st.pending.push_front(job_id.clone());
            } else {
                j.state = JobState::Lost;
                j.error = format!("node {node_id} stopped responding while the job was running");
                j.finished_ms = Some(now_ms());
                tracing::warn!(%job_id, %node_id, "job LOST");
            }
            st.dirty_jobs.insert(job_id);
        }
    }
}

fn tick(st: &mut State) {
    reap_dead(st);
    assign_pending(st);
    st.flush();
}

fn job_info(id: &str, j: &Job, with_output: bool, stdout_off: u64, stderr_off: u64) -> JobInfo {
    let runtime_ms = match (j.started_ms, j.finished_ms) {
        (Some(s), Some(f)) => f.saturating_sub(s),
        (Some(s), None) => now_ms().saturating_sub(s),
        _ => 0,
    };
    JobInfo {
        job_id: id.to_string(),
        state: j.state as i32,
        node_id: j.node_id.clone(),
        exit_code: j.exit_code,
        stdout: if with_output { tail(&j.stdout, stdout_off) } else { String::new() },
        stderr: if with_output { tail(&j.stderr, stderr_off) } else { String::new() },
        error: j.error.clone(),
        argv: j.argv.clone(),
        runtime_ms,
        attempts: j.attempts,
        output_blob: j.output_blob.clone(),
        stdout_len: j.stdout.len() as u64,
        stderr_len: j.stderr.len() as u64,
    }
}

// ---------------------------------------------------------------- gRPC

#[tonic::async_trait]
impl Symbion for Coordinator {
    // ---------------- workers ----------------

    async fn register(
        &self,
        req: Request<RegisterRequest>,
    ) -> Result<Response<RegisterResponse>, Status> {
        let r = req.into_inner();
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;

        // A known worker coming back (restart / reconnect): same identity, no join token.
        if !r.node_id.is_empty() {
            auth_node(st, &r.node_id, &r.node_secret)?;
            let n = st.nodes.get_mut(&r.node_id).expect("authenticated above");
            n.hostname = r.hostname;
            n.os = r.os;
            n.cpu_cores = r.cpu_cores;
            n.total_memory_bytes = r.total_memory_bytes;
            n.last_seen = Instant::now();
            st.dirty_nodes.insert(r.node_id.clone());
            tracing::info!(node_id = %r.node_id, "node reconnected");
            st.flush();
            return Ok(Response::new(RegisterResponse {
                node_id: r.node_id,
                heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
                node_secret: String::new(),
            }));
        }

        // A new worker: needs a valid, unexpired join token with uses left.
        let hash = sha256_hex(&r.join_token);
        let now = now_ms();
        match st.join_tokens.get_mut(&hash) {
            Some(t) if t.expires_ms > now && t.uses_left > 0 => {
                t.uses_left -= 1;
                st.dirty_tokens.insert(hash);
            }
            _ => {
                return Err(Status::unauthenticated(
                    "join token is invalid, expired, or already used up \
                     (create a new one with `symbion token new`)",
                ))
            }
        }
        let node_id = format!("node-{:04}", st.next_node);
        st.next_node += 1;
        let node_secret = random_hex(32);
        tracing::info!(%node_id, hostname = %r.hostname, cores = r.cpu_cores, "node registered");
        st.nodes.insert(
            node_id.clone(),
            Node {
                secret_hash: sha256_hex(&node_secret),
                revoked: false,
                hostname: r.hostname,
                os: r.os,
                cpu_cores: r.cpu_cores,
                total_memory_bytes: r.total_memory_bytes,
                created_ms: now,
                cpu_usage_percent: 0.0,
                available_memory_bytes: r.total_memory_bytes,
                load_avg_1m: 0.0,
                last_seen: Instant::now(),
                assigned: VecDeque::new(),
            },
        );
        st.dirty_nodes.insert(node_id.clone());
        tick(st); // a new node may unblock pending jobs
        Ok(Response::new(RegisterResponse {
            node_id,
            heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
            node_secret,
        }))
    }

    async fn heartbeat(
        &self,
        req: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let r = req.into_inner();
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        auth_node(st, &r.node_id, &r.node_secret)?;
        if let Some(n) = st.nodes.get_mut(&r.node_id) {
            n.cpu_usage_percent = r.cpu_usage_percent;
            n.available_memory_bytes = r.available_memory_bytes;
            n.load_avg_1m = r.load_avg_1m;
            n.last_seen = Instant::now();
        }
        // Tell the node to kill running jobs that were cancelled recently.
        let now = now_ms();
        let cancel_job_ids: Vec<String> = st
            .jobs
            .iter()
            .filter(|(_, j)| {
                j.state == JobState::Cancelled
                    && j.node_id == r.node_id
                    && j.started_ms.is_some()
                    && j.finished_ms.map_or(false, |f| now.saturating_sub(f) < CANCEL_REMINDER_MS)
            })
            .map(|(id, _)| id.clone())
            .collect();
        Ok(Response::new(HeartbeatResponse { cancel_job_ids }))
    }

    async fn poll_job(
        &self,
        req: Request<PollJobRequest>,
    ) -> Result<Response<PollJobResponse>, Status> {
        let r = req.into_inner();
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        auth_node(st, &r.node_id, &r.node_secret)?;
        let node = st.nodes.get_mut(&r.node_id).expect("authenticated above");
        let Some(job_id) = node.assigned.pop_front() else {
            return Ok(Response::new(PollJobResponse::default()));
        };
        let job = st.jobs.get_mut(&job_id).expect("assigned job exists");
        job.state = JobState::Running;
        job.started_ms = Some(now_ms());
        let resp = PollJobResponse {
            has_job: true,
            job_id: job_id.clone(),
            argv: job.argv.clone(),
            timeout_secs: job.timeout_secs,
            env: job.env.clone(),
            input_blob: job.input_blob.clone(),
            output_paths: job.output_paths.clone(),
        };
        tracing::info!(%job_id, node_id = %r.node_id, "job started");
        st.dirty_jobs.insert(job_id);
        st.flush();
        Ok(Response::new(resp))
    }

    async fn report_result(
        &self,
        req: Request<ReportResultRequest>,
    ) -> Result<Response<ReportResultResponse>, Status> {
        let r = req.into_inner();
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        auth_node(st, &r.node_id, &r.node_secret)?;
        let state = JobState::try_from(r.state)
            .map_err(|_| Status::invalid_argument("bad job state"))?;
        if !matches!(state, JobState::Succeeded | JobState::Failed | JobState::TimedOut) {
            return Err(Status::invalid_argument("agents may only report succeeded/failed/timed-out"));
        }
        let job = st
            .jobs
            .get_mut(&r.job_id)
            .ok_or_else(|| Status::not_found("no such job"))?;
        if job.node_id != r.node_id || job.state != JobState::Running {
            return Err(Status::failed_precondition(
                "job is not running on this node (it may have been cancelled or marked LOST)",
            ));
        }
        job.state = state;
        job.exit_code = r.exit_code;
        job.stdout = r.stdout;
        job.stderr = r.stderr;
        job.error = r.error;
        if !r.output_blob.is_empty() {
            if is_blob_id(&r.output_blob) && self.blob_dir.join(&r.output_blob).is_file() {
                job.output_blob = r.output_blob;
            } else {
                job.error.push_str(" [the worker's output files could not be stored]");
            }
        }
        job.finished_ms = Some(now_ms());
        tracing::info!(job_id = %r.job_id, ?state, exit_code = r.exit_code, "job finished");
        st.dirty_jobs.insert(r.job_id);
        st.flush();
        Ok(Response::new(ReportResultResponse {}))
    }

    async fn append_log(
        &self,
        req: Request<AppendLogRequest>,
    ) -> Result<Response<AppendLogResponse>, Status> {
        let r = req.into_inner();
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        auth_node(st, &r.node_id, &r.node_secret)?;
        let job = st
            .jobs
            .get_mut(&r.job_id)
            .filter(|j| j.state == JobState::Running && j.node_id == r.node_id)
            .ok_or_else(|| Status::failed_precondition("job is not running on this node"))?;
        let buf = if r.is_stderr { &mut job.stderr } else { &mut job.stdout };
        if r.offset == 0 {
            buf.clear(); // offset 0 = the worker restarts the log from scratch
        }
        if r.offset as usize == buf.len() && buf.len() + r.data.len() <= MAX_OUTPUT_BYTES {
            buf.push_str(&r.data);
        }
        // Live output is only a preview: the worker's final report is authoritative,
        // so it is not written to the database on every update.
        Ok(Response::new(AppendLogResponse { next_offset: buf.len() as u64 }))
    }

    async fn upload_blob(
        &self,
        req: Request<tonic::Streaming<UploadBlobRequest>>,
    ) -> Result<Response<UploadBlobResponse>, Status> {
        let mut stream = req.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty upload"))?;
        let header = match first.part {
            Some(Part::Header(h)) => h,
            _ => return Err(Status::invalid_argument("the first message must be the header")),
        };
        let auth = header.auth.unwrap_or_default();
        {
            // Authorise before accepting any data. The lock is released before any await.
            let guard = self.state.lock().unwrap();
            if !auth.admin_token.is_empty() {
                self.check_admin(&auth.admin_token)?;
            } else {
                auth_node(&guard, &auth.node_id, &auth.node_secret)?;
                match guard.jobs.get(&header.job_id) {
                    Some(j) if j.state == JobState::Running && j.node_id == auth.node_id => {}
                    _ => {
                        return Err(Status::permission_denied(
                            "uploads are only accepted for a job running on this node",
                        ))
                    }
                }
            }
        }

        let internal = |e: std::io::Error| Status::internal(format!("storage error: {e}"));
        std::fs::create_dir_all(&*self.blob_dir).map_err(internal)?;
        let tmp = self.blob_dir.join(format!("tmp-{}", random_hex(8)));
        let mut file = std::fs::File::create(&tmp).map_err(internal)?;
        let mut hasher = Sha256::new();
        let mut size = 0u64;

        let received: Result<(), Status> = async {
            while let Some(msg) = stream.message().await? {
                match msg.part {
                    Some(Part::Chunk(c)) => {
                        size += c.len() as u64;
                        if size > MAX_BLOB_BYTES {
                            return Err(Status::resource_exhausted(format!(
                                "upload is over the {} MB limit",
                                MAX_BLOB_BYTES / 1024 / 1024
                            )));
                        }
                        hasher.update(&c);
                        file.write_all(&c).map_err(internal)?;
                    }
                    _ => return Err(Status::invalid_argument("expected data chunks after the header")),
                }
            }
            Ok(())
        }
        .await;
        drop(file);
        if let Err(e) = received {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }

        let blob_id: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
        let dest = self.blob_dir.join(&blob_id);
        if dest.exists() {
            // Same content already stored: keep one copy and refresh its age so that
            // cleanup cannot remove it before the job that uses it is submitted.
            let _ = std::fs::remove_file(&tmp);
            let _ = std::fs::OpenOptions::new()
                .write(true)
                .open(&dest)
                .and_then(|f| f.set_modified(std::time::SystemTime::now()));
        } else {
            std::fs::rename(&tmp, &dest).map_err(internal)?;
        }
        tracing::info!(%blob_id, size, "file archive stored");
        Ok(Response::new(UploadBlobResponse { blob_id, size }))
    }

    type DownloadBlobStream = ReceiverStream<Result<BlobChunk, Status>>;

    async fn download_blob(
        &self,
        req: Request<DownloadBlobRequest>,
    ) -> Result<Response<Self::DownloadBlobStream>, Status> {
        let r = req.into_inner();
        let auth = r.auth.unwrap_or_default();
        if !is_blob_id(&r.blob_id) {
            return Err(Status::invalid_argument("bad blob id"));
        }
        {
            let guard = self.state.lock().unwrap();
            if !auth.admin_token.is_empty() {
                self.check_admin(&auth.admin_token)?;
            } else {
                // A worker may only fetch the input files of the job it is running.
                auth_node(&guard, &auth.node_id, &auth.node_secret)?;
                match guard.jobs.get(&r.job_id) {
                    Some(j)
                        if j.state == JobState::Running
                            && j.node_id == auth.node_id
                            && j.input_blob == r.blob_id => {}
                    _ => {
                        return Err(Status::permission_denied(
                            "this node may only download the files of a job it is running",
                        ))
                    }
                }
            }
        }
        let mut file = std::fs::File::open(self.blob_dir.join(&r.blob_id)).map_err(|_| {
            Status::not_found("file archive not found (it may have been cleaned up)")
        })?;
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            use std::io::Read;
            let mut buf = vec![0u8; BLOB_CHUNK];
            loop {
                match file.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.send(Ok(BlobChunk { data: buf[..n].to_vec() })).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                        break;
                    }
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    // ---------------- CLI (admin token) ----------------

    async fn list_nodes(
        &self,
        req: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        self.check_admin(&req.into_inner().token)?;
        let st = self.state.lock().unwrap();
        let mut out: Vec<NodeInfo> = st
            .nodes
            .iter()
            .map(|(id, n)| {
                let secs = n.last_seen.elapsed().as_secs();
                let status = if n.revoked {
                    NodeStatus::Revoked
                } else if secs < DEAD_AFTER_SECS {
                    NodeStatus::Alive
                } else {
                    NodeStatus::Dead
                };
                let running = st
                    .jobs
                    .values()
                    .filter(|j| j.state == JobState::Running && &j.node_id == id)
                    .count() as u32;
                NodeInfo {
                    node_id: id.clone(),
                    hostname: n.hostname.clone(),
                    os: n.os.clone(),
                    cpu_cores: n.cpu_cores,
                    total_memory_bytes: n.total_memory_bytes,
                    cpu_usage_percent: n.cpu_usage_percent,
                    available_memory_bytes: n.available_memory_bytes,
                    load_avg_1m: n.load_avg_1m,
                    status: status as i32,
                    secs_since_last_seen: secs,
                    jobs_running: running,
                    jobs_queued: n.assigned.len() as u32,
                }
            })
            .collect();
        out.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        Ok(Response::new(ListNodesResponse { nodes: out }))
    }

    async fn submit_job(
        &self,
        req: Request<SubmitJobRequest>,
    ) -> Result<Response<SubmitJobResponse>, Status> {
        let r = req.into_inner();
        self.check_admin(&r.token)?;
        if r.argv.is_empty() || r.argv[0].is_empty() {
            return Err(Status::invalid_argument("argv must contain a program to run"));
        }
        let timeout_secs = match r.timeout_secs {
            0 => DEFAULT_JOB_TIMEOUT_SECS,
            t => t.min(MAX_JOB_TIMEOUT_SECS),
        };
        if !r.input_blob.is_empty()
            && !(is_blob_id(&r.input_blob) && self.blob_dir.join(&r.input_blob).is_file())
        {
            return Err(Status::invalid_argument(
                "the uploaded files were not found (upload them again)",
            ));
        }
        if r.output_paths.len() > 50 {
            return Err(Status::invalid_argument("at most 50 --out paths"));
        }
        let mut output_paths = Vec::new();
        for p in &r.output_paths {
            output_paths.push(safe_rel(p).map_err(|e| Status::invalid_argument(e.to_string()))?);
        }
        let input_blob = r.input_blob;
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        let job_id = format!("job-{:04}", st.next_job);
        st.next_job += 1;
        tracing::info!(%job_id, argv = ?r.argv, timeout_secs, retry = r.retry, "job submitted");
        st.jobs.insert(
            job_id.clone(),
            Job {
                argv: r.argv,
                timeout_secs,
                env: r.env,
                retry: r.retry,
                attempts: 1,
                state: JobState::Queued,
                node_id: String::new(),
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
                error: String::new(),
                input_blob,
                output_paths,
                output_blob: String::new(),
                submitted_ms: now_ms(),
                started_ms: None,
                finished_ms: None,
            },
        );
        st.dirty_jobs.insert(job_id.clone());
        st.pending.push_back(job_id.clone());
        tick(st);
        Ok(Response::new(SubmitJobResponse { job_id }))
    }

    async fn get_job(&self, req: Request<GetJobRequest>) -> Result<Response<JobInfo>, Status> {
        let r = req.into_inner();
        self.check_admin(&r.token)?;
        let st = self.state.lock().unwrap();
        match st.jobs.get(&r.job_id) {
            Some(j) => Ok(Response::new(job_info(
                &r.job_id,
                j,
                true,
                r.stdout_offset,
                r.stderr_offset,
            ))),
            None => Err(Status::not_found(format!("no such job: {}", r.job_id))),
        }
    }

    async fn list_jobs(
        &self,
        req: Request<ListJobsRequest>,
    ) -> Result<Response<ListJobsResponse>, Status> {
        self.check_admin(&req.into_inner().token)?;
        let st = self.state.lock().unwrap();
        let mut jobs: Vec<JobInfo> =
            st.jobs.iter().map(|(id, j)| job_info(id, j, false, 0, 0)).collect();
        jobs.sort_by(|a, b| a.job_id.cmp(&b.job_id));
        Ok(Response::new(ListJobsResponse { jobs }))
    }

    async fn cancel_job(
        &self,
        req: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        let r = req.into_inner();
        self.check_admin(&r.token)?;
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        let (state, node_id) = match st.jobs.get(&r.job_id) {
            Some(j) => (j.state, j.node_id.clone()),
            None => return Err(Status::not_found(format!("no such job: {}", r.job_id))),
        };
        match state {
            JobState::Queued => st.pending.retain(|id| id != &r.job_id),
            JobState::Assigned => {
                if let Some(n) = st.nodes.get_mut(&node_id) {
                    n.assigned.retain(|id| id != &r.job_id);
                }
            }
            JobState::Running => {} // the node is told to kill it on its next heartbeat
            _ => return Err(Status::failed_precondition("job has already finished")),
        }
        let job = st.jobs.get_mut(&r.job_id).expect("checked above");
        job.state = JobState::Cancelled;
        job.error = "cancelled by user".into();
        job.finished_ms = Some(now_ms());
        tracing::info!(job_id = %r.job_id, "job cancelled");
        st.dirty_jobs.insert(r.job_id);
        st.flush();
        Ok(Response::new(CancelJobResponse { state: JobState::Cancelled as i32 }))
    }

    async fn create_join_token(
        &self,
        req: Request<CreateJoinTokenRequest>,
    ) -> Result<Response<CreateJoinTokenResponse>, Status> {
        let r = req.into_inner();
        self.check_admin(&r.token)?;
        let ttl = match r.ttl_secs {
            0 => 3600u64,
            t => (t as u64).min(30 * 24 * 3600),
        };
        let uses = r.max_uses.clamp(1, 1000);
        let token = random_hex(16);
        let expires_ms = now_ms() + ttl * 1000;
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        let hash = sha256_hex(&token);
        st.join_tokens.insert(hash.clone(), JoinToken { expires_ms, uses_left: uses });
        st.dirty_tokens.insert(hash);
        st.flush();
        tracing::info!(ttl_secs = ttl, uses, "join token created");
        Ok(Response::new(CreateJoinTokenResponse {
            join_token: token,
            expires_unix_secs: expires_ms / 1000,
        }))
    }

    async fn revoke_node(
        &self,
        req: Request<RevokeNodeRequest>,
    ) -> Result<Response<RevokeNodeResponse>, Status> {
        let r = req.into_inner();
        self.check_admin(&r.token)?;
        let mut guard = self.state.lock().unwrap();
        let st: &mut State = &mut guard;
        match st.nodes.get_mut(&r.node_id) {
            Some(n) => n.revoked = true,
            None => return Err(Status::not_found(format!("no such node: {}", r.node_id))),
        }
        st.dirty_nodes.insert(r.node_id.clone());
        tracing::warn!(node_id = %r.node_id, "node revoked");
        tick(st); // its queued/running jobs are handled right away
        Ok(Response::new(RevokeNodeResponse {}))
    }
}

/// Start the coordinator and run until Ctrl-C.
pub async fn serve(addr: SocketAddr, data_dir: PathBuf) -> Result<()> {
    let material = certs::load_or_create(&data_dir)?;
    let db = Db::open(&data_dir.join("symbion.db"))?;
    let mut state = State::load(db)?;

    // A join token for the first workers, so setup needs no extra step.
    let join_token = random_hex(16);
    let hash = sha256_hex(&join_token);
    state.join_tokens.insert(
        hash.clone(),
        JoinToken { expires_ms: now_ms() + STARTUP_JOIN_TTL_SECS * 1000, uses_left: STARTUP_JOIN_USES },
    );
    state.dirty_tokens.insert(hash);
    state.flush();
    let code = encode_join_code(&material.ca_pem, &join_token)?;

    println!("Symbion coordinator");
    println!("  data dir:    {}", data_dir.display());
    println!("  listening:   {addr}  (TLS)");
    println!("  admin token: {}   (the CLI on this machine reads it automatically)", data_dir.join("admin-token").display());
    println!();
    println!("Add a worker (this code is valid for {} minutes, {} uses):", STARTUP_JOIN_TTL_SECS / 60, STARTUP_JOIN_USES);
    println!("  symbion join <this-machine-ip>:{} --code {code}", addr.port());
    println!();

    let blob_dir = data_dir.join("blobs");
    std::fs::create_dir_all(&blob_dir)?;
    let svc = Coordinator {
        admin_token: Arc::new(material.admin_token),
        state: Arc::new(Mutex::new(state)),
        blob_dir: Arc::new(blob_dir),
    };
    gc_blobs(&svc);

    // Background scheduler / failure detector (and, every 10 minutes, file cleanup).
    let bg = svc.clone();
    tokio::spawn(async move {
        let mut ticks = 0u64;
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            {
                let mut guard = bg.state.lock().unwrap();
                tick(&mut guard);
            }
            ticks += 1;
            if ticks % 1200 == 0 {
                gc_blobs(&bg);
            }
        }
    });

    let tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(material.server_pem, material.server_key));
    tracing::info!(%addr, "coordinator listening (TLS)");
    tonic::transport::Server::builder()
        .tls_config(tls)?
        .add_service(SymbionServer::new(svc))
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutting down");
        })
        .await?;
    Ok(())
}
