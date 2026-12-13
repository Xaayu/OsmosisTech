//! The node agent: registers, sends heartbeats, polls for jobs and runs them.
//! The agent only makes OUTBOUND connections, so workers need no open ports.
//!
//! SECURITY: jobs run with the agent's own user rights and NO sandbox.
//! Only join machines whose owners trust the coordinator. Sandboxing comes later.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use symbion_core::proto::symbion_client::SymbionClient;
use symbion_core::proto::{
    HeartbeatRequest, JobState, PollJobRequest, PollJobResponse, RegisterRequest,
    ReportResultRequest,
};
use symbion_core::{MAX_OUTPUT_BYTES, POLL_INTERVAL_MS};
use sysinfo::System;
use tokio::process::Command;
use tokio::sync::Notify;
use tonic::transport::Channel;
use tonic::Code;

/// job_id -> signal used to kill that job when the coordinator says it was cancelled.
type Cancels = Arc<Mutex<HashMap<String, Arc<Notify>>>>;

/// One job at a time per agent in M2 (so results are easy to reason about).
const MAX_CONCURRENT_JOBS: usize = 1;

async fn register(
    client: &mut SymbionClient<Channel>,
    sys: &System,
    token: &str,
) -> Result<(String, u32), tonic::Status> {
    let resp = client
        .register(RegisterRequest {
            join_token: token.to_string(),
            hostname: System::host_name().unwrap_or_else(|| "unknown".into()),
            cpu_cores: sys.cpus().len() as u32,
            total_memory_bytes: sys.total_memory(),
            os: System::long_os_version().unwrap_or_else(|| "unknown".into()),
        })
        .await?
        .into_inner();
    Ok((resp.node_id, resp.heartbeat_interval_secs.max(1)))
}

struct Outcome {
    state: JobState,
    exit_code: i32,
    stdout: String,
    stderr: String,
    error: String,
}

impl Outcome {
    fn failed(error: String) -> Self {
        Outcome { state: JobState::Failed, exit_code: -1, stdout: String::new(), stderr: String::new(), error }
    }
}

fn clip(bytes: &[u8]) -> String {
    let mut s = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_OUTPUT_BYTES)]).into_owned();
    if bytes.len() > MAX_OUTPUT_BYTES {
        s.push_str("\n[output truncated]");
    }
    s
}

/// Run one job in a private temp directory with a timeout.
/// Returns None if the job was cancelled (the child is killed, nothing is reported).
async fn execute(job: &PollJobResponse, cancel: Arc<Notify>) -> Option<Outcome> {
    let dir = std::env::temp_dir().join(format!("symbion-{}-{}", job.job_id, std::process::id()));
    if let Err(e) = std::fs::create_dir_all(&dir) {
        return Some(Outcome::failed(format!("cannot create work dir: {e}")));
    }

    let mut cmd = Command::new(&job.argv[0]);
    cmd.args(&job.argv[1..])
        .envs(&job.env)
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true); // dropping the future (timeout / cancel) kills the child

    let mut cancelled = false;
    let outcome = match cmd.spawn() {
        Err(e) => Outcome::failed(format!("cannot start '{}': {e}", job.argv[0])),
        Ok(child) => {
            let limit = Duration::from_secs(job.timeout_secs as u64);
            tokio::select! {
                res = tokio::time::timeout(limit, child.wait_with_output()) => match res {
                    Err(_) => Outcome {
                        state: JobState::TimedOut,
                        exit_code: -1,
                        stdout: String::new(),
                        stderr: String::new(),
                        error: format!("timed out after {}s and was killed", job.timeout_secs),
                    },
                    Ok(Err(e)) => Outcome::failed(format!("failed while running: {e}")),
                    Ok(Ok(out)) => {
                        let code = out.status.code().unwrap_or(-1);
                        Outcome {
                            state: if out.status.success() { JobState::Succeeded } else { JobState::Failed },
                            exit_code: code,
                            stdout: clip(&out.stdout),
                            stderr: clip(&out.stderr),
                            error: String::new(),
                        }
                    }
                },
                _ = cancel.notified() => {
                    cancelled = true;
                    Outcome::failed(String::new())
                }
            }
        }
    };
    let _ = std::fs::remove_dir_all(&dir);
    if cancelled { None } else { Some(outcome) }
}

/// Run a job and report the result (retrying if the coordinator is briefly unreachable).
async fn run_job(
    mut client: SymbionClient<Channel>,
    token: String,
    node_id: String,
    job: PollJobResponse,
    running: Arc<AtomicUsize>,
    cancels: Cancels,
) {
    tracing::info!(job_id = %job.job_id, argv = ?job.argv, "running job");
    let notify = Arc::new(Notify::new());
    cancels.lock().unwrap().insert(job.job_id.clone(), notify.clone());
    let outcome = execute(&job, notify).await;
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
                token: token.clone(),
                node_id: node_id.clone(),
                job_id: job.job_id.clone(),
                state: o.state as i32,
                exit_code: o.exit_code,
                stdout: o.stdout.clone(),
                stderr: o.stderr.clone(),
                error: o.error.clone(),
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
pub async fn run(coordinator_addr: String, token: String) -> anyhow::Result<()> {
    let url = if coordinator_addr.starts_with("http") {
        coordinator_addr
    } else {
        format!("http://{coordinator_addr}")
    };

    let mut sys = System::new_all();

    // Connect + register, retrying until it works.
    let (mut client, mut node_id, mut interval) = loop {
        match SymbionClient::connect(url.clone()).await {
            Ok(mut c) => {
                sys.refresh_all();
                match register(&mut c, &sys, &token).await {
                    Ok((id, iv)) => break (c, id, iv),
                    Err(s) if s.code() == Code::Unauthenticated => {
                        anyhow::bail!("join token rejected by coordinator");
                    }
                    Err(e) => tracing::warn!("register failed: {e}"),
                }
            }
            Err(e) => tracing::warn!("cannot reach coordinator at {url}: {e}"),
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    };
    tracing::info!(%node_id, "joined cluster; waiting for jobs");

    let running = Arc::new(AtomicUsize::new(0));
    let cancels: Cancels = Arc::new(Mutex::new(HashMap::new()));
    let mut last_heartbeat = Instant::now();
    let mut need_reregister = false;

    loop {
        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;

        if need_reregister {
            sys.refresh_all();
            match register(&mut client, &sys, &token).await {
                Ok((id, iv)) => {
                    node_id = id;
                    interval = iv;
                    need_reregister = false;
                    last_heartbeat = Instant::now();
                    tracing::info!(%node_id, "re-registered");
                }
                Err(e) => {
                    tracing::warn!("re-register failed: {e}");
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
                Err(s) if s.code() == Code::NotFound => {
                    tracing::warn!("coordinator forgot us, re-registering");
                    need_reregister = true;
                    continue;
                }
                Err(e) => tracing::warn!("heartbeat failed: {e}"),
            }
        }

        // Ask for work if we have a free slot
        if running.load(Ordering::SeqCst) < MAX_CONCURRENT_JOBS {
            let req = PollJobRequest { token: token.clone(), node_id: node_id.clone() };
            match client.poll_job(req).await {
                Ok(resp) => {
                    let job = resp.into_inner();
                    if job.has_job {
                        running.fetch_add(1, Ordering::SeqCst);
                        tokio::spawn(run_job(
                            client.clone(),
                            token.clone(),
                            node_id.clone(),
                            job,
                            running.clone(),
                            cancels.clone(),
                        ));
                    }
                }
                Err(s) if s.code() == Code::NotFound => need_reregister = true,
                Err(e) => tracing::warn!("poll failed: {e}"),
            }
        }
    }
}
