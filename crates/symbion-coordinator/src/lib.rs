//! The coordinator: node registry, job queue, scheduler and gRPC server.
//! State is in memory. SQLite persistence arrives in M4.
//!
//! M3 scheduling: strict Round Robin over ALIVE nodes. A job is assigned to a node
//! as soon as one is available and then waits in that node's own queue. This is
//! deliberately naive (it ignores load and speed); Weighted RR and load-aware
//! scheduling come later and will be benchmarked against this baseline.
//!
//! Failure handling: a background tick (every 500 ms) notices dead nodes.
//!   * jobs that were only queued on the node go back to the pending queue
//!   * a job that was RUNNING there becomes LOST, or is re-queued once if --retry

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use symbion_core::proto::symbion_server::{Symbion, SymbionServer};
use symbion_core::proto::*;
use symbion_core::{
    DEAD_AFTER_SECS, DEFAULT_JOB_TIMEOUT_SECS, HEARTBEAT_INTERVAL_SECS, MAX_JOB_TIMEOUT_SECS,
};
use tonic::{Request, Response, Status};

/// Max total attempts for a --retry job (first run + one retry).
const MAX_ATTEMPTS: u32 = 2;
/// How long after cancelling a running job we keep telling its node to kill it.
const CANCEL_REMINDER_SECS: u64 = 30;

struct Node {
    hostname: String,
    os: String,
    cpu_cores: u32,
    total_memory_bytes: u64,
    cpu_usage_percent: f32,
    available_memory_bytes: u64,
    load_avg_1m: f64,
    last_seen: Instant,
    /// Jobs assigned to this node that it has not started yet.
    assigned: VecDeque<String>,
}

impl Node {
    fn is_alive(&self) -> bool {
        self.last_seen.elapsed().as_secs() < DEAD_AFTER_SECS
    }
}

struct Job {
    argv: Vec<String>,
    timeout_secs: u32,
    env: HashMap<String, String>,
    retry: bool,
    attempts: u32,
    state: JobState,
    node_id: String,
    exit_code: i32,
    stdout: String,
    stderr: String,
    error: String,
    started: Option<Instant>,
    finished: Option<Instant>,
}

#[derive(Default)]
struct State {
    nodes: HashMap<String, Node>,
    jobs: HashMap<String, Job>,
    /// Jobs not yet assigned to any node (e.g. no node is alive).
    pending: VecDeque<String>,
    /// Round Robin position: the node that received the previous job.
    last_assigned: Option<String>,
    next_node: u64,
    next_job: u64,
}

#[derive(Clone)]
pub struct Coordinator {
    token: Arc<String>,
    state: Arc<Mutex<State>>,
}

impl Coordinator {
    pub fn new(token: String) -> Self {
        Self {
            token: Arc::new(token),
            state: Arc::new(Mutex::new(State { next_node: 1, next_job: 1, ..Default::default() })),
        }
    }

    fn check_token(&self, t: &str) -> Result<(), Status> {
        if t != self.token.as_str() {
            return Err(Status::unauthenticated("invalid token"));
        }
        Ok(())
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
        st.last_assigned = Some(node_id.clone());
        tracing::info!(%job_id, %node_id, "job assigned (round robin)");
    }
}

/// Deal with jobs that were on nodes that stopped sending heartbeats.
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
            tracing::warn!(%job_id, %node_id, "node died before starting job; rescheduling");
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
                j.started = None;
                tracing::warn!(%job_id, %node_id, attempt = j.attempts, "node died; retrying job");
                st.pending.push_front(job_id);
            } else {
                j.state = JobState::Lost;
                j.error = format!("node {node_id} stopped responding while the job was running");
                j.finished = Some(Instant::now());
                tracing::warn!(%job_id, %node_id, "job LOST");
            }
        }
    }
}

fn tick(st: &mut State) {
    reap_dead(st);
    assign_pending(st);
}

fn job_info(id: &str, j: &Job, with_output: bool) -> JobInfo {
    let runtime_ms = match (j.started, j.finished) {
        (Some(s), Some(f)) => f.duration_since(s).as_millis() as u64,
        (Some(s), None) => s.elapsed().as_millis() as u64,
        _ => 0,
    };
    JobInfo {
        job_id: id.to_string(),
        state: j.state as i32,
        node_id: j.node_id.clone(),
        exit_code: j.exit_code,
        stdout: if with_output { j.stdout.clone() } else { String::new() },
        stderr: if with_output { j.stderr.clone() } else { String::new() },
        error: j.error.clone(),
        argv: j.argv.clone(),
        runtime_ms,
        attempts: j.attempts,
    }
}

// ---------------------------------------------------------------- gRPC

#[tonic::async_trait]
impl Symbion for Coordinator {
    // ---------------- nodes ----------------

    async fn register(
        &self,
        req: Request<RegisterRequest>,
    ) -> Result<Response<RegisterResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.join_token)?;
        let mut st = self.state.lock().unwrap();
        let node_id = format!("node-{:04}", st.next_node);
        st.next_node += 1;
        tracing::info!(%node_id, hostname = %r.hostname, cores = r.cpu_cores, "node registered");
        st.nodes.insert(
            node_id.clone(),
            Node {
                hostname: r.hostname,
                os: r.os,
                cpu_cores: r.cpu_cores,
                total_memory_bytes: r.total_memory_bytes,
                cpu_usage_percent: 0.0,
                available_memory_bytes: r.total_memory_bytes,
                load_avg_1m: 0.0,
                last_seen: Instant::now(),
                assigned: VecDeque::new(),
            },
        );
        tick(&mut st); // a new node may unblock pending jobs
        Ok(Response::new(RegisterResponse {
            node_id,
            heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
        }))
    }

    async fn heartbeat(
        &self,
        req: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let r = req.into_inner();
        let mut st = self.state.lock().unwrap();
        match st.nodes.get_mut(&r.node_id) {
            Some(n) => {
                n.cpu_usage_percent = r.cpu_usage_percent;
                n.available_memory_bytes = r.available_memory_bytes;
                n.load_avg_1m = r.load_avg_1m;
                n.last_seen = Instant::now();
            }
            None => return Err(Status::not_found("unknown node, please re-register")),
        }
        // Tell the node to kill running jobs that were cancelled recently.
        let cancel_job_ids: Vec<String> = st
            .jobs
            .iter()
            .filter(|(_, j)| {
                j.state == JobState::Cancelled
                    && j.node_id == r.node_id
                    && j.started.is_some()
                    && j.finished.map_or(false, |f| f.elapsed().as_secs() < CANCEL_REMINDER_SECS)
            })
            .map(|(id, _)| id.clone())
            .collect();
        Ok(Response::new(HeartbeatResponse { cancel_job_ids }))
    }

    async fn list_nodes(
        &self,
        _req: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        let st = self.state.lock().unwrap();
        let mut out: Vec<NodeInfo> = st
            .nodes
            .iter()
            .map(|(id, n)| {
                let secs = n.last_seen.elapsed().as_secs();
                let status =
                    if secs < DEAD_AFTER_SECS { NodeStatus::Alive } else { NodeStatus::Dead };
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

    // ---------------- jobs ----------------

    async fn submit_job(
        &self,
        req: Request<SubmitJobRequest>,
    ) -> Result<Response<SubmitJobResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        if r.argv.is_empty() || r.argv[0].is_empty() {
            return Err(Status::invalid_argument("argv must contain a program to run"));
        }
        let timeout_secs = match r.timeout_secs {
            0 => DEFAULT_JOB_TIMEOUT_SECS,
            t => t.min(MAX_JOB_TIMEOUT_SECS),
        };
        let mut st = self.state.lock().unwrap();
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
                started: None,
                finished: None,
            },
        );
        st.pending.push_back(job_id.clone());
        tick(&mut st);
        Ok(Response::new(SubmitJobResponse { job_id }))
    }

    async fn get_job(&self, req: Request<GetJobRequest>) -> Result<Response<JobInfo>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        let st = self.state.lock().unwrap();
        match st.jobs.get(&r.job_id) {
            Some(j) => Ok(Response::new(job_info(&r.job_id, j, true))),
            None => Err(Status::not_found(format!("no such job: {}", r.job_id))),
        }
    }

    async fn list_jobs(
        &self,
        req: Request<ListJobsRequest>,
    ) -> Result<Response<ListJobsResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        let st = self.state.lock().unwrap();
        let mut jobs: Vec<JobInfo> =
            st.jobs.iter().map(|(id, j)| job_info(id, j, false)).collect();
        jobs.sort_by(|a, b| a.job_id.cmp(&b.job_id));
        Ok(Response::new(ListJobsResponse { jobs }))
    }

    async fn poll_job(
        &self,
        req: Request<PollJobRequest>,
    ) -> Result<Response<PollJobResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        let mut st = self.state.lock().unwrap();
        let node = st
            .nodes
            .get_mut(&r.node_id)
            .ok_or_else(|| Status::not_found("unknown node, please re-register"))?;
        let Some(job_id) = node.assigned.pop_front() else {
            return Ok(Response::new(PollJobResponse::default()));
        };
        let job = st.jobs.get_mut(&job_id).expect("assigned job exists");
        job.state = JobState::Running;
        job.started = Some(Instant::now());
        tracing::info!(%job_id, node_id = %r.node_id, "job started");
        Ok(Response::new(PollJobResponse {
            has_job: true,
            job_id,
            argv: job.argv.clone(),
            timeout_secs: job.timeout_secs,
            env: job.env.clone(),
        }))
    }

    async fn report_result(
        &self,
        req: Request<ReportResultRequest>,
    ) -> Result<Response<ReportResultResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        let state = JobState::try_from(r.state)
            .map_err(|_| Status::invalid_argument("bad job state"))?;
        if !matches!(state, JobState::Succeeded | JobState::Failed | JobState::TimedOut) {
            return Err(Status::invalid_argument("agents may only report succeeded/failed/timed-out"));
        }
        let mut st = self.state.lock().unwrap();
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
        job.finished = Some(Instant::now());
        tracing::info!(job_id = %r.job_id, ?state, exit_code = r.exit_code, "job finished");
        Ok(Response::new(ReportResultResponse {}))
    }

    async fn cancel_job(
        &self,
        req: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        let r = req.into_inner();
        self.check_token(&r.token)?;
        let mut st = self.state.lock().unwrap();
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
        job.finished = Some(Instant::now());
        tracing::info!(job_id = %r.job_id, "job cancelled");
        Ok(Response::new(CancelJobResponse { state: JobState::Cancelled as i32 }))
    }
}

/// Run the coordinator until Ctrl-C.
pub async fn serve(addr: SocketAddr, token: String) -> anyhow::Result<()> {
    let svc = Coordinator::new(token);

    // Background scheduler / failure detector.
    let bg = svc.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut st = bg.state.lock().unwrap();
            tick(&mut st);
        }
    });

    tracing::info!(%addr, "coordinator listening");
    tonic::transport::Server::builder()
        .add_service(SymbionServer::new(svc))
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutting down");
        })
        .await?;
    Ok(())
}
