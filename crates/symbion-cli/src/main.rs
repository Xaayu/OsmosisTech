use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};
use clap::{Args, Parser, Subcommand};
use symbion_core::proto::symbion_client::SymbionClient;
use symbion_core::proto::{
    CancelJobRequest, GetJobRequest, JobInfo, JobState, ListJobsRequest, ListNodesRequest,
    NodeStatus, SubmitJobRequest,
};
use symbion_core::DEFAULT_PORT;
use tonic::transport::Channel;

#[derive(Parser)]
#[command(name = "symbion", version, about = "Every computer gives. Every computer receives.")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

/// How to reach the coordinator.
#[derive(Args)]
struct Conn {
    /// Coordinator address
    #[arg(long, default_value = "127.0.0.1:7777", env = "SYMBION_COORDINATOR")]
    coordinator: String,
    /// Cluster token (the same one workers join with)
    #[arg(long, env = "SYMBION_TOKEN")]
    token: Option<String>,
}

impl Conn {
    async fn client(&self) -> anyhow::Result<SymbionClient<Channel>> {
        SymbionClient::connect(format!("http://{}", self.coordinator))
            .await
            .map_err(|e| anyhow!("cannot reach coordinator at {}: {e}", self.coordinator))
    }
    fn token(&self) -> anyhow::Result<String> {
        self.token
            .clone()
            .ok_or_else(|| anyhow!("a token is required: pass --token <TOKEN> or set SYMBION_TOKEN"))
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordinator (the hub)
    Coordinator {
        #[command(subcommand)]
        action: CoordAction,
    },
    /// Join a coordinator as a worker node (a symbiont)
    Join {
        /// Coordinator address, e.g. 192.168.1.10:7777
        addr: String,
        /// Cluster token printed by the coordinator
        #[arg(long)]
        token: String,
    },
    /// List nodes and their resources
    Nodes {
        #[command(flatten)]
        conn: Conn,
    },
    /// Run a command on a worker:  symbion run -- python hello.py
    Run {
        #[command(flatten)]
        conn: Conn,
        /// Kill the job after this many seconds
        #[arg(long, default_value_t = 60)]
        timeout: u32,
        /// Environment variable for the job (repeatable): --env KEY=VALUE
        #[arg(long = "env", value_name = "KEY=VALUE")]
        env: Vec<String>,
        /// If the worker dies mid-job, run it once more on another node
        /// (the job must be safe to run twice)
        #[arg(long)]
        retry: bool,
        /// Print the job id and return immediately instead of waiting
        #[arg(long)]
        detach: bool,
        /// The command and its arguments (after `--`)
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// List all jobs (state, node, exit code)
    Jobs {
        #[command(flatten)]
        conn: Conn,
    },
    /// Cancel a queued or running job
    Cancel {
        job_id: String,
        #[command(flatten)]
        conn: Conn,
    },
    /// Show the state of a job
    Status {
        job_id: String,
        #[command(flatten)]
        conn: Conn,
    },
    /// Show a job's stdout and stderr
    Logs {
        job_id: String,
        #[command(flatten)]
        conn: Conn,
    },
}

#[derive(Subcommand)]
enum CoordAction {
    /// Start the coordinator
    Start {
        /// Address to listen on
        #[arg(long, default_value_t = SocketAddr::from(([0, 0, 0, 0], DEFAULT_PORT)))]
        listen: SocketAddr,
        /// Cluster token (generated randomly if omitted)
        #[arg(long)]
        token: Option<String>,
    },
}

fn random_token() -> String {
    // Good enough for now (no external crate). Replaced by real expiring tokens in M4.
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let a = RandomState::new().build_hasher().finish();
    let b = RandomState::new().build_hasher().finish();
    format!("{a:016x}{b:016x}")
}

fn gb(bytes: u64) -> f64 {
    bytes as f64 / 1024.0 / 1024.0 / 1024.0
}

fn state_name(s: i32) -> &'static str {
    match JobState::try_from(s) {
        Ok(JobState::Queued) => "QUEUED",
        Ok(JobState::Running) => "RUNNING",
        Ok(JobState::Succeeded) => "SUCCEEDED",
        Ok(JobState::Failed) => "FAILED",
        Ok(JobState::TimedOut) => "TIMED_OUT",
        Ok(JobState::Assigned) => "ASSIGNED",
        Ok(JobState::Lost) => "LOST",
        Ok(JobState::Cancelled) => "CANCELLED",
        _ => "UNKNOWN",
    }
}

/// Only jobs that actually ran to an exit have a meaningful exit code.
fn has_exit_code(s: i32) -> bool {
    matches!(JobState::try_from(s), Ok(JobState::Succeeded | JobState::Failed))
}

fn is_final(s: i32) -> bool {
    matches!(
        JobState::try_from(s),
        Ok(JobState::Succeeded
            | JobState::Failed
            | JobState::TimedOut
            | JobState::Lost
            | JobState::Cancelled)
    )
}

async fn fetch_job(
    client: &mut SymbionClient<Channel>,
    token: &str,
    job_id: &str,
) -> anyhow::Result<JobInfo> {
    let info = client
        .get_job(GetJobRequest { token: token.to_string(), job_id: job_id.to_string() })
        .await
        .map_err(|s| anyhow!("{}", s.message()))?
        .into_inner();
    Ok(info)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    match Cli::parse().cmd {
        Cmd::Coordinator { action: CoordAction::Start { listen, token } } => {
            let token = token.unwrap_or_else(random_token);
            println!("Symbion coordinator starting on {listen}");
            println!("Join workers with:\n  symbion join <this-machine-ip>:{} --token {token}", listen.port());
            println!("Submit jobs with:\n  symbion run --token {token} -- <command>");
            symbion_coordinator::serve(listen, token).await
        }
        Cmd::Join { addr, token } => symbion_agent::run(addr, token).await,
        Cmd::Nodes { conn } => {
            let mut client = conn.client().await?;
            let nodes = client.list_nodes(ListNodesRequest {}).await?.into_inner().nodes;
            if nodes.is_empty() {
                println!("No nodes registered yet.");
                return Ok(());
            }
            println!("{:<10} {:<18} {:<6} {:>5} {:>6} {:>15} {:>6} {:>7}  {}",
                "ID", "HOST", "STATUS", "CORES", "CPU%", "RAM free/total", "LOAD", "JOBS", "SEEN");
            for n in nodes {
                let status = match NodeStatus::try_from(n.status) {
                    Ok(NodeStatus::Alive) => "alive",
                    Ok(NodeStatus::Dead) => "DEAD",
                    _ => "?",
                };
                let jobs = format!("{}r/{}q", n.jobs_running, n.jobs_queued);
                println!("{:<10} {:<18} {:<6} {:>5} {:>5.1}% {:>6.1}/{:<6.1}GB {:>6.2} {:>7}  {}s ago",
                    n.node_id, n.hostname, status, n.cpu_cores, n.cpu_usage_percent,
                    gb(n.available_memory_bytes), gb(n.total_memory_bytes),
                    n.load_avg_1m, jobs, n.secs_since_last_seen);
            }
            Ok(())
        }
        Cmd::Run { conn, timeout, env, retry, detach, command } => {
            let token = conn.token()?;
            let mut client = conn.client().await?;
            let mut env_map = HashMap::new();
            for kv in env {
                let (k, v) = kv
                    .split_once('=')
                    .ok_or_else(|| anyhow!("--env expects KEY=VALUE, got '{kv}'"))?;
                env_map.insert(k.to_string(), v.to_string());
            }
            let job_id = client
                .submit_job(SubmitJobRequest {
                    token: token.clone(),
                    argv: command,
                    timeout_secs: timeout,
                    env: env_map,
                    retry,
                })
                .await
                .map_err(|s| anyhow!("submit failed: {}", s.message()))?
                .into_inner()
                .job_id;
            if detach {
                println!("{job_id}");
                return Ok(());
            }
            eprintln!("submitted {job_id}");
            let start = Instant::now();
            let mut hinted = false;
            loop {
                let info = fetch_job(&mut client, &token, &job_id).await?;
                if is_final(info.state) {
                    let tries = if info.attempts > 1 { format!(", attempt {}", info.attempts) } else { String::new() };
                    eprintln!("{} on {} ({} ms{tries})", state_name(info.state), info.node_id, info.runtime_ms);
                    print!("{}", info.stdout);
                    eprint!("{}", info.stderr);
                    if !info.error.is_empty() {
                        eprintln!("error: {}", info.error);
                    }
                    let code = match JobState::try_from(info.state) {
                        Ok(JobState::Succeeded) => 0,
                        Ok(JobState::TimedOut) => 124,
                        Ok(JobState::Lost) => 125,
                        Ok(JobState::Cancelled) => 130,
                        _ if info.exit_code > 0 => info.exit_code,
                        _ => 1,
                    };
                    std::process::exit(code);
                }
                if !hinted
                    && start.elapsed() > Duration::from_secs(5)
                    && JobState::try_from(info.state) == Ok(JobState::Queued)
                {
                    eprintln!("still queued: waiting for a free worker (is one running `symbion join`?)");
                    hinted = true;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        Cmd::Jobs { conn } => {
            let token = conn.token()?;
            let mut client = conn.client().await?;
            let jobs = client
                .list_jobs(ListJobsRequest { token })
                .await
                .map_err(|s| anyhow!("{}", s.message()))?
                .into_inner()
                .jobs;
            if jobs.is_empty() {
                println!("No jobs yet.");
                return Ok(());
            }
            println!("{:<10} {:<10} {:<10} {:>5} {:>4} {:>9}  {}",
                "ID", "STATE", "NODE", "EXIT", "TRY", "TIME(ms)", "COMMAND");
            for j in jobs {
                let mut cmd = j.argv.join(" ");
                if cmd.chars().count() > 40 {
                    cmd = cmd.chars().take(37).collect::<String>() + "...";
                }
                let exit = if has_exit_code(j.state) { j.exit_code.to_string() } else { "-".into() };
                let node = if j.node_id.is_empty() { "-" } else { j.node_id.as_str() };
                println!("{:<10} {:<10} {:<10} {:>5} {:>4} {:>9}  {}",
                    j.job_id, state_name(j.state), node, exit, j.attempts, j.runtime_ms, cmd);
            }
            Ok(())
        }
        Cmd::Cancel { job_id, conn } => {
            let token = conn.token()?;
            let mut client = conn.client().await?;
            client
                .cancel_job(CancelJobRequest { token, job_id: job_id.clone() })
                .await
                .map_err(|s| anyhow!("cancel failed: {}", s.message()))?;
            println!("{job_id} cancelled (a running job is killed within ~5s)");
            Ok(())
        }
        Cmd::Status { job_id, conn } => {
            let token = conn.token()?;
            let mut client = conn.client().await?;
            let info = fetch_job(&mut client, &token, &job_id).await?;
            println!("job:      {}", info.job_id);
            println!("state:    {}", state_name(info.state));
            if info.attempts > 1 {
                println!("attempt:  {}", info.attempts);
            }
            println!("command:  {}", info.argv.join(" "));
            if !info.node_id.is_empty() {
                println!("node:     {}", info.node_id);
            }
            if has_exit_code(info.state) {
                println!("exit:     {}", info.exit_code);
            }
            if is_final(info.state) {
                println!("runtime:  {} ms", info.runtime_ms);
            }
            if !info.error.is_empty() {
                println!("error:    {}", info.error);
            }
            Ok(())
        }
        Cmd::Logs { job_id, conn } => {
            let token = conn.token()?;
            let mut client = conn.client().await?;
            let info = fetch_job(&mut client, &token, &job_id)
                .await
                .context("could not fetch job")?;
            if !is_final(info.state) {
                eprintln!("(job is {}; output is available once it finishes)", state_name(info.state));
            }
            print!("{}", info.stdout);
            eprint!("{}", info.stderr);
            Ok(())
        }
    }
}
