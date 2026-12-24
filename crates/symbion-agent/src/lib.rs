//! The node agent: registers, sends heartbeats, polls for jobs and runs them.
//! The agent only makes OUTBOUND connections, so workers need no open ports.
//!
//! SECURITY: jobs run with the agent's own user rights and NO sandbox.
//! Only join machines whose owners trust the coordinator. Sandboxing comes later.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail};
use symbion_core::proto::symbion_client::SymbionClient;
use symbion_core::proto::{
    AppendLogRequest, BlobAuth, HeartbeatRequest, JobState, PollJobRequest, PollJobResponse,
    RegisterRequest, ReportResultRequest,
};
use symbion_core::security::{decode_join_code, is_blob_id, sha256_bytes_hex, write_secret};
use symbion_core::{archive, blob, conn, MAX_OUTPUT_BYTES, POLL_INTERVAL_MS};
use sysinfo::System;
use tokio::process::Command;
use tokio::sync::Notify;
use tonic::transport::Channel;
use tonic::Code;

/// job_id -> signal used to kill that job when the coordinator says it was cancelled.
type Cancels = Arc<Mutex<HashMap<String, Arc<Notify>>>>;

/// One job at a time per agent in M2 (so results are easy to reason about).
const MAX_CONCURRENT_JOBS: usize = 1;

/// How this agent proves who it is when it registers.
enum Auth {
    /// First time: exchange a join token for a node identity.
    Join(String),
    /// Already known: reconnect with the saved identity.
    Resume { node_id: String, secret: String },
}

struct Registered {
    node_id: String,
    node_secret: String,
    interval: u32,
}

async fn register(
    client: &mut SymbionClient<Channel>,
    sys: &System,
    auth: &Auth,
) -> Result<Registered, tonic::Status> {
    let (join_token, node_id, node_secret) = match auth {
        Auth::Join(t) => (t.clone(), String::new(), String::new()),
        Auth::Resume { node_id, secret } => (String::new(), node_id.clone(), secret.clone()),
    };
    let resp = client
        .register(RegisterRequest {
            join_token,
            node_id,
            node_secret: node_secret.clone(),
            hostname: System::host_name().unwrap_or_else(|| "unknown".into()),
            cpu_cores: sys.cpus().len() as u32,
            total_memory_bytes: sys.total_memory(),
            os: System::long_os_version().unwrap_or_else(|| "unknown".into()),
        })
        .await?
        .into_inner();
    Ok(Registered {
        node_id: resp.node_id,
        // a resumed node keeps the secret it already had
        node_secret: if resp.node_secret.is_empty() { node_secret } else { resp.node_secret },
        interval: resp.heartbeat_interval_secs.max(1),
    })
}

fn save_identity(dir: &Path, ca_pem: &str, node_id: &str, secret: &str) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("ca.pem"), ca_pem)?;
    write_secret(&dir.join("node.creds"), &format!("{node_id}\n{secret}\n"))?;
    Ok(())
}

fn load_identity(dir: &Path) -> anyhow::Result<(String, String, String)> {
    let ca = std::fs::read_to_string(dir.join("ca.pem"));
    let creds = std::fs::read_to_string(dir.join("node.creds"));
    let (Ok(ca), Ok(creds)) = (ca, creds) else {
        bail!(
            "no saved worker identity in {}.\n  Join once with the code printed by the coordinator:\n  symbion join <coordinator-ip>:7777 --code <CODE>",
            dir.display()
        );
    };
    let mut lines = creds.lines();
    match (lines.next(), lines.next()) {
        (Some(id), Some(secret)) if !id.is_empty() && !secret.is_empty() => {
            Ok((ca, id.to_string(), secret.to_string()))
        }
        _ => bail!("the saved worker identity in {} is damaged; join again with --code", dir.display()),
    }
}

struct Outcome {
    state: JobState,
    exit_code: i32,
    stdout: String,
    stderr: String,
    error: String,
    output_blob: String,
}

impl Outcome {
    fn failed(error: String) -> Self {
        Outcome {
            state: JobState::Failed,
            exit_code: -1,
            stdout: String::new(),
            stderr: String::new(),
            error,
            output_blob: String::new(),
        }
    }
}

fn clip(bytes: &[u8]) -> String {
    let mut s = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_OUTPUT_BYTES)]).into_owned();
    if bytes.len() > MAX_OUTPUT_BYTES {
        s.push_str("\n[output truncated]\n");
    }
    s
}

// ---------------------------------------------------------------- live output

/// Everything the job has printed so far (capped), shared between the reader tasks,
/// the live-log pusher and the final report.
#[derive(Default)]
struct Live {
    out: Vec<u8>,
    err: Vec<u8>,
}
type SharedLive = Arc<Mutex<Live>>;

/// Read a pipe to the end. It keeps draining even when the cap is reached, so a chatty
/// job can never block on a full pipe.
async fn pump<R: tokio::io::AsyncRead + Unpin>(mut rd: R, live: SharedLive, is_err: bool) {
    use tokio::io::AsyncReadExt;
    let mut chunk = [0u8; 8192];
    loop {
        match rd.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let mut l = live.lock().unwrap();
                let buf = if is_err { &mut l.err } else { &mut l.out };
                let room = (MAX_OUTPUT_BYTES + 1).saturating_sub(buf.len());
                buf.extend_from_slice(&chunk[..n.min(room)]);
            }
        }
    }
}

/// How far we have got in one stream: bytes of the raw buffer consumed, and the length
/// of the (lossily decoded) text the coordinator has acknowledged.
#[derive(Clone, Copy, Default)]
struct Pos {
    raw: usize,
    text: usize,
}

/// Once a second, send new COMPLETE lines to the coordinator so `symbion logs -f` and
/// `symbion run` can show output while the job is still running. Offsets make it safe
/// to repeat; if the coordinator lost track (e.g. it restarted), start over from 0.
async fn push_logs(
    mut client: SymbionClient<Channel>,
    node_id: String,
    node_secret: String,
    job_id: String,
    live: SharedLive,
    stop: Arc<Notify>,
) {
    let mut pos = [Pos::default(); 2];
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = stop.notified() => return,
        }
        for (i, is_err) in [(0usize, false), (1usize, true)] {
            let (text, raw_end) = {
                let l = live.lock().unwrap();
                let buf = if is_err { &l.err } else { &l.out };
                let limit = buf.len().min(MAX_OUTPUT_BYTES);
                if pos[i].raw >= limit {
                    continue;
                }
                let window = &buf[pos[i].raw..limit];
                match window.iter().rposition(|b| *b == b'\n') {
                    None => continue, // no complete line yet
                    Some(k) => (String::from_utf8_lossy(&window[..=k]).into_owned(), pos[i].raw + k + 1),
                }
            };
            if pos[i].text + text.len() > MAX_OUTPUT_BYTES {
                continue; // the final report still carries the (truncated) output
            }
            let expected = (pos[i].text + text.len()) as u64;
            let res = client
                .append_log(AppendLogRequest {
                    node_id: node_id.clone(),
                    node_secret: node_secret.clone(),
                    job_id: job_id.clone(),
                    is_stderr: is_err,
                    offset: pos[i].text as u64,
                    data: text,
                })
                .await;
            match res.map(|r| r.into_inner().next_offset) {
                Ok(next) if next == expected => {
                    pos[i] = Pos { raw: raw_end, text: expected as usize };
                }
                Ok(_) => pos[i] = Pos::default(), // out of step: resend from the start
                Err(e) => tracing::debug!("live log update failed: {e}"),
            }
        }
    }
}

// ---------------------------------------------------------------- files

/// A relative program path like ./run.sh means "inside the job folder".
fn resolve_program(argv0: &str, dir: &Path) -> PathBuf {
    let has_sep = argv0.contains('/') || argv0.contains('\\');
    let p = Path::new(argv0);
    if has_sep && p.is_relative() && dir.join(p).exists() {
        dir.join(p)
    } else {
        PathBuf::from(argv0)
    }
}

/// Download (or reuse from the local cache) the job's input archive and unpack it into
/// the job folder. The archive is verified against its SHA-256 id before use.
async fn prepare_input(
    mut client: SymbionClient<Channel>,
    node_id: &str,
    node_secret: &str,
    job: &PollJobResponse,
    dir: &Path,
    cache_dir: &Path,
) -> anyhow::Result<()> {
    if !is_blob_id(&job.input_blob) {
        bail!("the coordinator sent an invalid file id");
    }
    std::fs::create_dir_all(cache_dir)?;
    let cached = cache_dir.join(&job.input_blob);
    let data = match std::fs::read(&cached) {
        Ok(d) if sha256_bytes_hex(&d) == job.input_blob => {
            tracing::info!(job_id = %job.job_id, "using cached input files");
            d
        }
        _ => {
            let auth = BlobAuth {
                node_id: node_id.to_string(),
                node_secret: node_secret.to_string(),
                ..Default::default()
            };
            let d = blob::download(&mut client, auth, &job.input_blob, &job.job_id).await?;
            if sha256_bytes_hex(&d) != job.input_blob {
                bail!("the downloaded files are corrupt (checksum mismatch)");
            }
            tracing::info!(job_id = %job.job_id, kb = d.len() / 1024, "downloaded input files");
            let _ = std::fs::write(&cached, &d);
            d
        }
    };
    let dest = dir.to_path_buf();
    let sum = tokio::task::spawn_blocking(move || archive::unpack(&data, &dest)).await??;
    tracing::info!(job_id = %job.job_id, files = sum.files, "input files unpacked");
    Ok(())
}

/// Pack the job's requested output paths and upload them. Returns (blob id, note); the
/// note says what went wrong (missing paths, upload failure) and is added to the job's
/// error text. It never changes whether the job itself succeeded.
async fn collect_outputs(
    mut client: SymbionClient<Channel>,
    node_id: &str,
    node_secret: &str,
    job: &PollJobResponse,
    dir: &Path,
) -> (String, String) {
    let paths = job.output_paths.clone();
    let d = dir.to_path_buf();
    let packed = tokio::task::spawn_blocking(move || archive::pack_outputs(&d, &paths)).await;
    let (data, summary, missing) = match packed {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return (String::new(), format!("could not pack the output files: {e}")),
        Err(e) => return (String::new(), format!("could not pack the output files: {e}")),
    };
    let mut notes = Vec::new();
    if !missing.is_empty() {
        notes.push(format!("output path(s) not found: {}", missing.join(", ")));
    }
    if summary.files == 0 {
        if missing.is_empty() {
            notes.push("no output files were produced".to_string());
        }
        return (String::new(), notes.join("; "));
    }
    let auth = BlobAuth {
        node_id: node_id.to_string(),
        node_secret: node_secret.to_string(),
        ..Default::default()
    };
    match blob::upload(&mut client, auth, &job.job_id, data).await {
        Ok(id) => (id, notes.join("; ")),
        Err(e) => {
            notes.push(format!("could not upload the output files: {e}"));
            (String::new(), notes.join("; "))
        }
    }
}

fn prune_cache(dir: &Path) {
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let old = e
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .map_or(false, |age| age.as_secs() > 24 * 3600);
            if old {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
}

// ---------------------------------------------------------------- running a job

/// Run one job in a private temp folder: unpack its files, start the command, stream its
/// output, enforce the timeout, then pack and upload the requested output files.
/// Returns None if the job was cancelled (the process is killed, nothing is reported).
async fn execute(
    client: &SymbionClient<Channel>,
    node_id: &str,
    node_secret: &str,
    job: &PollJobResponse,
    cancel: Arc<Notify>,
    cache_dir: &Path,
) -> Option<Outcome> {
    let dir = std::env::temp_dir().join(format!("symbion-{}-{}", job.job_id, std::process::id()));
    if let Err(e) = std::fs::create_dir_all(&dir) {
        return Some(Outcome::failed(format!("cannot create work dir: {e}")));
    }

    if !job.input_blob.is_empty() {
        if let Err(e) =
            prepare_input(client.clone(), node_id, node_secret, job, &dir, cache_dir).await
        {
            let _ = std::fs::remove_dir_all(&dir);
            return Some(Outcome::failed(format!("could not prepare the job's files: {e}")));
        }
    }

    let program = resolve_program(&job.argv[0], &dir);
    let mut cmd = Command::new(&program);
    cmd.args(&job.argv[1..])
        .envs(&job.env)
        .env("SYMBION_JOB_ID", &job.job_id)
        .env("SYMBION_NODE_ID", node_id)
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&dir);
            return Some(Outcome::failed(format!("cannot start '{}': {e}", job.argv[0])));
        }
    };

    let live: SharedLive = Arc::default();
    let mut readers = Vec::new();
    if let Some(o) = child.stdout.take() {
        readers.push(tokio::spawn(pump(o, live.clone(), false)));
    }
    if let Some(e) = child.stderr.take() {
        readers.push(tokio::spawn(pump(e, live.clone(), true)));
    }
    let stop = Arc::new(Notify::new());
    let pusher = tokio::spawn(push_logs(
        client.clone(),
        node_id.to_string(),
        node_secret.to_string(),
        job.job_id.clone(),
        live.clone(),
        stop.clone(),
    ));

    enum End {
        Exited(std::io::Result<std::process::ExitStatus>),
        TimedOut,
        Cancelled,
    }
    let limit = Duration::from_secs(job.timeout_secs as u64);
    let end = tokio::select! {
        st = child.wait() => End::Exited(st),
        _ = tokio::time::sleep(limit) => End::TimedOut,
        _ = cancel.notified() => End::Cancelled,
    };
    if !matches!(end, End::Exited(_)) {
        let _ = child.kill().await;
    }
    // After the process is gone its pipes close. A grandchild that inherited them can keep
    // them open, so give the readers a moment, then stop waiting.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        for h in readers.iter_mut() {
            let _ = h.await;
        }
    })
    .await;
    for h in &readers {
        h.abort(); // a no-op for readers that already finished
    }
    stop.notify_one();
    let _ = pusher.await;

    if matches!(end, End::Cancelled) {
        let _ = std::fs::remove_dir_all(&dir);
        return None;
    }

    let (stdout, stderr) = {
        let l = live.lock().unwrap();
        (clip(&l.out), clip(&l.err))
    };
    let mut o = match end {
        End::Exited(Ok(st)) => Outcome {
            state: if st.success() { JobState::Succeeded } else { JobState::Failed },
            exit_code: st.code().unwrap_or(-1),
            stdout,
            stderr,
            error: String::new(),
            output_blob: String::new(),
        },
        End::Exited(Err(e)) => Outcome {
            stdout,
            stderr,
            ..Outcome::failed(format!("failed while running: {e}"))
        },
        End::TimedOut => Outcome {
            state: JobState::TimedOut,
            exit_code: -1,
            stdout,
            stderr,
            error: format!("timed out after {}s and was killed", job.timeout_secs),
            output_blob: String::new(),
        },
        End::Cancelled => unreachable!("handled above"),
    };

    if !job.output_paths.is_empty() {
        let (blob_id, note) =
            collect_outputs(client.clone(), node_id, node_secret, job, &dir).await;
        o.output_blob = blob_id;
        if !note.is_empty() {
            if !o.error.is_empty() {
                o.error.push_str("; ");
            }
            o.error.push_str(&note);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    Some(o)
}

/// Run a job and report the result (retrying if the coordinator is briefly unreachable).
async fn run_job(
    mut client: SymbionClient<Channel>,
    node_secret: String,
    node_id: String,
    job: PollJobResponse,
    running: Arc<AtomicUsize>,
    cancels: Cancels,
    cache_dir: PathBuf,
) {
    tracing::info!(job_id = %job.job_id, argv = ?job.argv, "running job");
    let notify = Arc::new(Notify::new());
    cancels.lock().unwrap().insert(job.job_id.clone(), notify.clone());
    let outcome = execute(&client, &node_id, &node_secret, &job, notify, &cache_dir).await;
    cancels.lock().unwrap().remove(&job.job_id);
    let Some(o) = outcome else {
        tracing::info!(job_id = %job.job_id, "job cancelled and killed");
        running.fetch_sub(1, Ordering::SeqCst);
        return;
    };
    tracing::info!(job_id = %job.job_id, state = ?o.state, exit_code = o.exit_code, "job done");
    for attempt in 1..=5 {
        let res = client
            .report_result(ReportResultRequest {
                node_secret: node_secret.clone(),
                node_id: node_id.clone(),
                job_id: job.job_id.clone(),
                state: o.state as i32,
                exit_code: o.exit_code,
                stdout: o.stdout.clone(),
                stderr: o.stderr.clone(),
                error: o.error.clone(),
                output_blob: o.output_blob.clone(),
            })
            .await;
        match res {
            Ok(_) => break,
            Err(e) if matches!(e.code(), Code::FailedPrecondition | Code::NotFound) => {
                tracing::warn!("coordinator no longer expects this result ({}); dropping it", e.message());
                break;
            }
            Err(e) => {
                tracing::warn!(attempt, "could not report result: {e}");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
    running.fetch_sub(1, Ordering::SeqCst);
}

/// Join the cluster, heartbeat, and run jobs forever.
///
/// `code` is the join code printed by the coordinator (first time only). After a
/// successful join the worker saves its identity in `data_dir`, so later restarts need
/// no code.
pub async fn run(addr: String, code: Option<String>, data_dir: PathBuf) -> anyhow::Result<()> {
    let (ca_pem, mut auth, fresh) = match code {
        Some(code) => {
            let (ca_pem, token) = decode_join_code(&code)?;
            (ca_pem, Auth::Join(token), true)
        }
        None => {
            let (ca, node_id, secret) = load_identity(&data_dir)?;
            (ca, Auth::Resume { node_id, secret }, false)
        }
    };

    conn::validate_ca(&ca_pem)?;
    let cache_dir = data_dir.join("cache");
    prune_cache(&cache_dir);

    let mut sys = System::new_all();

    // Connect + register, retrying until it works.
    let (mut client, reg) = loop {
        match conn::connect(&addr, &ca_pem).await {
            Ok(mut c) => {
                sys.refresh_all();
                match register(&mut c, &sys, &auth).await {
                    Ok(r) => break (c, r),
                    // Wrong/expired token or revoked node: retrying will not help.
                    Err(s) if s.code() == Code::Unauthenticated => {
                        bail!("the coordinator rejected this worker: {}", s.message());
                    }
                    Err(e) => tracing::warn!("register failed: {e}"),
                }
            }
            Err(e) => tracing::warn!("{e}"),
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    };
    let Registered { node_id, node_secret, interval } = reg;
    let mut node_id = node_id;
    let node_secret = node_secret;
    let interval = interval;

    if fresh {
        save_identity(&data_dir, &ca_pem, &node_id, &node_secret)
            .map_err(|e| anyhow!("joined, but could not save the worker identity: {e}"))?;
        tracing::info!(dir = %data_dir.display(), "worker identity saved (next time: no code needed)");
    }
    auth = Auth::Resume { node_id: node_id.clone(), secret: node_secret.clone() };
    tracing::info!(%node_id, "joined cluster; waiting for jobs");

    let running = Arc::new(AtomicUsize::new(0));
    let cancels: Cancels = Arc::new(Mutex::new(HashMap::new()));
    let mut last_heartbeat = Instant::now();
    let mut need_resume = false;

    loop {
        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;

        if need_resume {
            sys.refresh_all();
            match register(&mut client, &sys, &auth).await {
                Ok(r) => {
                    node_id = r.node_id;
                    need_resume = false;
                    last_heartbeat = Instant::now();
                    tracing::info!(%node_id, "reconnected");
                }
                Err(s) if s.code() == Code::Unauthenticated => {
                    bail!(
                        "the coordinator no longer accepts this worker ({}). \
                         It was probably revoked; join again with a new --code.",
                        s.message()
                    );
                }
                Err(e) => {
                    tracing::warn!("reconnect failed: {e}");
                    continue;
                }
            }
        }

        // Heartbeat
        if last_heartbeat.elapsed() >= Duration::from_secs(interval as u64) {
            sys.refresh_cpu_usage();
            sys.refresh_memory();
            let req = HeartbeatRequest {
                node_id: node_id.clone(),
                node_secret: node_secret.clone(),
                cpu_usage_percent: sys.global_cpu_info().cpu_usage(),
                available_memory_bytes: sys.available_memory(),
                load_avg_1m: System::load_average().one,
            };
            match client.heartbeat(req).await {
                Ok(resp) => {
                    last_heartbeat = Instant::now();
                    for id in resp.into_inner().cancel_job_ids {
                        if let Some(n) = cancels.lock().unwrap().get(&id) {
                            tracing::info!(job_id = %id, "cancel requested by coordinator");
                            n.notify_one();
                        }
                    }
                }
                Err(s) if s.code() == Code::Unauthenticated => {
                    need_resume = true;
                    continue;
                }
                Err(e) => tracing::warn!("heartbeat failed: {e}"),
            }
        }

        // Ask for work if we have a free slot
        if running.load(Ordering::SeqCst) < MAX_CONCURRENT_JOBS {
            let req = PollJobRequest { node_id: node_id.clone(), node_secret: node_secret.clone() };
            match client.poll_job(req).await {
                Ok(resp) => {
                    let job = resp.into_inner();
                    if job.has_job {
                        running.fetch_add(1, Ordering::SeqCst);
                        tokio::spawn(run_job(
                            client.clone(),
                            node_secret.clone(),
                            node_id.clone(),
                            job,
                            running.clone(),
                            cancels.clone(),
                            cache_dir.clone(),
                        ));
                    }
                }
                Err(s) if s.code() == Code::Unauthenticated => need_resume = true,
                Err(e) => tracing::warn!("poll failed: {e}"),
            }
        }
    }
}
