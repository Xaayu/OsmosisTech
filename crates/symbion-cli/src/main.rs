use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};
use clap::{Args, Parser, Subcommand};
use symbion_core::proto::symbion_client::SymbionClient;
use symbion_core::proto::{
    CancelJobRequest, CreateJoinTokenRequest, GetJobRequest, JobInfo, JobState, ListJobsRequest,
    ListNodesRequest, NodeStatus, RevokeNodeRequest, SubmitJobRequest,
};
use symbion_core::proto::BlobAuth;
use symbion_core::security::{encode_join_code, sha256_bytes_hex};
use symbion_core::{archive, blob, conn, paths, DEFAULT_PORT};
use tonic::transport::Channel;

#[derive(Parser)]
#[command(name = "symbion", version, about = "Every computer gives. Every computer receives.")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

/// How to reach (and authenticate to) the coordinator.
///
/// On the coordinator's own machine nothing needs to be set: the CA certificate and
/// the admin token are read from the coordinator's data directory. From another
/// machine, copy `ca.pem` and the admin token there and pass --ca / --token.
#[derive(Args)]
struct Conn {
    /// Coordinator address
    #[arg(long, default_value = "127.0.0.1:7777", env = "SYMBION_COORDINATOR")]
    coordinator: String,
    /// Admin token (default: read from the coordinator data directory)
    #[arg(long, env = "SYMBION_TOKEN")]
    token: Option<String>,
    /// Cluster CA certificate, ca.pem (default: from the coordinator data directory)
    #[arg(long, env = "SYMBION_CA")]
    ca: Option<PathBuf>,
    /// Coordinator data directory, if you started it with a custom --data-dir
    #[arg(long, env = "SYMBION_COORDINATOR_DIR")]
    coordinator_dir: Option<PathBuf>,
}

impl Conn {
    fn dir(&self) -> PathBuf {
        self.coordinator_dir.clone().unwrap_or_else(paths::coordinator_dir)
    }
    fn ca_pem(&self) -> anyhow::Result<String> {
        let path = self.ca.clone().unwrap_or_else(|| self.dir().join("ca.pem"));
        std::fs::read_to_string(&path).map_err(|e| {
            anyhow!(
                "cannot read the cluster CA certificate at {} ({e}).\n  \
                 On the coordinator machine it is created at first start.\n  \
                 On another machine, copy ca.pem there and pass --ca <path> (or set SYMBION_CA).",
                path.display()
            )
        })
    }
    fn admin_token(&self) -> anyhow::Result<String> {
        if let Some(t) = &self.token {
            return Ok(t.trim().to_string());
        }
        let path = self.dir().join("admin-token");
        std::fs::read_to_string(&path).map(|s| s.trim().to_string()).map_err(|_| {
            anyhow!(
                "no admin token: pass --token <TOKEN> or set SYMBION_TOKEN.\n  \
                 (On the coordinator machine it is read automatically from {}.)",
                path.display()
            )
        })
    }
    async fn client(&self) -> anyhow::Result<SymbionClient<Channel>> {
        conn::connect(&self.coordinator, &self.ca_pem()?).await
    }
}

/// "30s", "15m", "2h", "7d" (a bare number means seconds)
fn parse_duration(s: &str) -> anyhow::Result<u32> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('s') => (&s[..s.len() - 1], 1u64),
        Some('m') => (&s[..s.len() - 1], 60),
        Some('h') => (&s[..s.len() - 1], 3600),
        Some('d') => (&s[..s.len() - 1], 86400),
        _ => (s, 1),
    };
    let n: u64 = num.parse().map_err(|_| anyhow!("bad duration '{s}' (try 30m, 2h, 7d)"))?;
    Ok((n * mult).min(u32::MAX as u64) as u32)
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
        /// Join code printed by the coordinator (needed only the first time)
        #[arg(long)]
        code: Option<String>,
        /// Where this worker keeps its saved identity
        #[arg(long)]
        data_dir: Option<PathBuf>,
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
        /// Ship this folder (or file) to the worker; the command runs inside it
        #[arg(long, value_name = "PATH")]
        files: Option<PathBuf>,
        /// File or folder (relative to the job folder) to send back afterwards (repeatable)
        #[arg(long = "out", value_name = "PATH")]
        out: Vec<String>,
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
    /// Create join codes for new workers
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Cut a worker off: its credentials stop working immediately
    Revoke {
        node_id: String,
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
        /// Keep showing new output until the job ends
        #[arg(short, long)]
        follow: bool,
        #[command(flatten)]
        conn: Conn,
    },
    /// Download the output files of a finished job (see `run --out`)
    Fetch {
        job_id: String,
        /// Folder to unpack into (default: ./<job-id>-output)
        #[arg(short, long, value_name = "DIR")]
        output: Option<PathBuf>,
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
        /// Where the coordinator keeps its certificates, tokens and database
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum TokenAction {
    /// Create a new join code (expiring, limited uses)
    New {
        /// How long the code stays valid: 30s, 15m, 2h, 7d
        #[arg(long, default_value = "1h")]
        ttl: String,
        /// How many workers may join with it
        #[arg(long, default_value_t = 1)]
        uses: u32,
        #[command(flatten)]
        conn: Conn,
    },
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

async fn get_job_from(
    client: &mut SymbionClient<Channel>,
    token: &str,
    job_id: &str,
    stdout_offset: u64,
    stderr_offset: u64,
) -> anyhow::Result<JobInfo> {
    Ok(client
        .get_job(GetJobRequest {
            token: token.to_string(),
            job_id: job_id.to_string(),
            stdout_offset,
            stderr_offset,
        })
        .await
        .map_err(|s| anyhow!("{}", s.message()))?
        .into_inner())
}

async fn fetch_job(
    client: &mut SymbionClient<Channel>,
    token: &str,
    job_id: &str,
) -> anyhow::Result<JobInfo> {
    get_job_from(client, token, job_id, 0, 0).await
}

/// Show a job's output as it arrives until the job ends; returns its final state.
async fn follow_job(
    client: &mut SymbionClient<Channel>,
    token: &str,
    job_id: &str,
) -> anyhow::Result<JobInfo> {
    let (mut so, mut se) = (0u64, 0u64);
    let start = Instant::now();
    let mut hinted = false;
    loop {
        let info = get_job_from(client, token, job_id, so, se).await?;
        if info.stdout_len < so || info.stderr_len < se {
            // The job was restarted on another worker (--retry): its output starts over.
            eprintln!("--- the job was restarted; its output starts over ---");
            so = 0;
            se = 0;
            continue;
        }
        print!("{}", info.stdout);
        eprint!("{}", info.stderr);
        let _ = std::io::stdout().flush();
        so = info.stdout_len;
        se = info.stderr_len;
        if is_final(info.state) {
            return Ok(info);
        }
        if !hinted
            && start.elapsed() > Duration::from_secs(5)
            && matches!(JobState::try_from(info.state), Ok(JobState::Queued))
        {
            eprintln!("still queued: waiting for a worker (is one running `symbion join`?)");
            hinted = true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn human(bytes: usize) -> String {
    if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / 1024.0 / 1024.0)
    } else {
        format!("{} KB", (bytes + 1023) / 1024)
    }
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
        Cmd::Coordinator { action: CoordAction::Start { listen, data_dir } } => {
            let dir = data_dir.unwrap_or_else(paths::coordinator_dir);
            symbion_coordinator::serve(listen, dir).await
        }
        Cmd::Join { addr, code, data_dir } => {
            let dir = data_dir.unwrap_or_else(paths::agent_dir);
            symbion_agent::run(addr, code, dir).await
        }
        Cmd::Nodes { conn } => {
            let token = conn.admin_token()?;
            let mut client = conn.client().await?;
            let nodes = client
                .list_nodes(ListNodesRequest { token })
                .await
                .map_err(|s| anyhow!("{}", s.message()))?
                .into_inner()
                .nodes;
            if nodes.is_empty() {
                println!("No nodes registered yet.");
                return Ok(());
            }
            println!("{:<10} {:<18} {:<7} {:>5} {:>6} {:>15} {:>6} {:>7}  {}",
                "ID", "HOST", "STATUS", "CORES", "CPU%", "RAM free/total", "LOAD", "JOBS", "SEEN");
            for n in nodes {
                let status = match NodeStatus::try_from(n.status) {
                    Ok(NodeStatus::Alive) => "alive",
                    Ok(NodeStatus::Dead) => "DEAD",
                    Ok(NodeStatus::Revoked) => "REVOKED",
                    _ => "?",
                };
                let jobs = format!("{}r/{}q", n.jobs_running, n.jobs_queued);
                println!("{:<10} {:<18} {:<7} {:>5} {:>5.1}% {:>6.1}/{:<6.1}GB {:>6.2} {:>7}  {}s ago",
                    n.node_id, n.hostname, status, n.cpu_cores, n.cpu_usage_percent,
                    gb(n.available_memory_bytes), gb(n.total_memory_bytes),
                    n.load_avg_1m, jobs, n.secs_since_last_seen);
            }
            Ok(())
        }
        Cmd::Run { conn, timeout, env, retry, files, out, detach, command } => {
            let token = conn.admin_token()?;
            let mut env_map = HashMap::new();
            for kv in env {
                let (k, v) = kv
                    .split_once('=')
                    .ok_or_else(|| anyhow!("--env expects KEY=VALUE, got '{kv}'"))?;
                env_map.insert(k.to_string(), v.to_string());
            }
            for o in &out {
                archive::safe_rel(o)?; // fail early on a bad --out path
            }
            // Pack the files before connecting, so a bad path fails immediately.
            let packed = match &files {
                Some(path) => {
                    let (data, sum) = archive::pack_input(path)?;
                    if sum.files == 0 {
                        return Err(anyhow!("there is nothing to ship in {}", path.display()));
                    }
                    eprintln!("packed {} file(s), {} compressed", sum.files, human(data.len()));
                    if !sum.skipped.is_empty() {
                        eprintln!("  left out: {}", sum.skipped.join(", "));
                    }
                    Some(data)
                }
                None => None,
            };
            let mut client = conn.client().await?;
            let input_blob = match packed {
                Some(data) => {
                    let auth = BlobAuth { admin_token: token.clone(), ..Default::default() };
                    blob::upload(&mut client, auth, "", data).await?
                }
                None => String::new(),
            };
            let job_id = client
                .submit_job(SubmitJobRequest {
                    token: token.clone(),
                    argv: command,
                    timeout_secs: timeout,
                    env: env_map,
                    retry,
                    input_blob,
                    output_paths: out,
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
            let info = follow_job(&mut client, &token, &job_id).await?;
            let tries = if info.attempts > 1 { format!(", attempt {}", info.attempts) } else { String::new() };
            eprintln!("{} on {} ({} ms{tries})", state_name(info.state), info.node_id, info.runtime_ms);
            if !info.error.is_empty() {
                eprintln!("error: {}", info.error);
            }
            if !info.output_blob.is_empty() {
                eprintln!("output files ready: symbion fetch {job_id}");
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
        Cmd::Jobs { conn } => {
            let token = conn.admin_token()?;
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
                let mut cmd = j.argv.join(" ").replace(|c: char| c.is_control(), " ");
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
            let token = conn.admin_token()?;
            let mut client = conn.client().await?;
            client
                .cancel_job(CancelJobRequest { token, job_id: job_id.clone() })
                .await
                .map_err(|s| anyhow!("cancel failed: {}", s.message()))?;
            println!("{job_id} cancelled (a running job is killed within ~5s)");
            Ok(())
        }
        Cmd::Token { action: TokenAction::New { ttl, uses, conn } } => {
            let token = conn.admin_token()?;
            let ca_pem = conn.ca_pem()?;
            let ttl_secs = parse_duration(&ttl)?;
            let mut client = conn.client().await?;
            let resp = client
                .create_join_token(CreateJoinTokenRequest { token, ttl_secs, max_uses: uses })
                .await
                .map_err(|s| anyhow!("{}", s.message()))?
                .into_inner();
            let code = encode_join_code(&ca_pem, &resp.join_token)?;
            println!("Join code (valid {ttl}, {uses} use(s)):");
            println!("  symbion join <coordinator-ip>:{} --code {code}", DEFAULT_PORT);
            Ok(())
        }
        Cmd::Revoke { node_id, conn } => {
            let token = conn.admin_token()?;
            let mut client = conn.client().await?;
            client
                .revoke_node(RevokeNodeRequest { token, node_id: node_id.clone() })
                .await
                .map_err(|s| anyhow!("revoke failed: {}", s.message()))?;
            println!("{node_id} revoked: its credentials no longer work and its jobs were rescheduled or marked LOST");
            Ok(())
        }
        Cmd::Status { job_id, conn } => {
            let token = conn.admin_token()?;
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
            println!("output:   {} bytes stdout, {} bytes stderr", info.stdout_len, info.stderr_len);
            if !info.output_blob.is_empty() {
                println!("files:    ready (symbion fetch {})", info.job_id);
            }
            Ok(())
        }
        Cmd::Logs { job_id, follow, conn } => {
            let token = conn.admin_token()?;
            let mut client = conn.client().await?;
            if follow {
                let info = follow_job(&mut client, &token, &job_id).await?;
                eprintln!("--- {} ---", state_name(info.state));
                return Ok(());
            }
            let info = fetch_job(&mut client, &token, &job_id)
                .await
                .context("could not fetch job")?;
            if !is_final(info.state) {
                eprintln!("(job is {}; showing the output so far, use -f to follow)", state_name(info.state));
            }
            print!("{}", info.stdout);
            eprint!("{}", info.stderr);
            Ok(())
        }
        Cmd::Fetch { job_id, output, conn } => {
            let token = conn.admin_token()?;
            let mut client = conn.client().await?;
            let info = fetch_job(&mut client, &token, &job_id).await?;
            if info.output_blob.is_empty() {
                return Err(anyhow!(
                    "{job_id} has no output files{}",
                    if is_final(info.state) {
                        " (did you pass --out? did the job create those paths? check `symbion status`)"
                    } else {
                        " yet: the job is still running"
                    }
                ));
            }
            let auth = BlobAuth { admin_token: token, ..Default::default() };
            let data = blob::download(&mut client, auth, &info.output_blob, "").await?;
            if sha256_bytes_hex(&data) != info.output_blob {
                return Err(anyhow!("the downloaded files are corrupt (checksum mismatch)"));
            }
            let dir = output.unwrap_or_else(|| PathBuf::from(format!("{job_id}-output")));
            let sum = archive::unpack(&data, &dir)?;
            println!("{} file(s), {} bytes written to {}", sum.files, sum.bytes, dir.display());
            Ok(())
        }
    }
}
