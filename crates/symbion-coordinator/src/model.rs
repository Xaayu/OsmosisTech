//! In-memory data model. Everything except live stats is mirrored into SQLite.

use std::collections::{HashMap, VecDeque};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use symbion_core::proto::JobState;
use symbion_core::DEAD_AFTER_SECS;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct Node {
    /// SHA-256 of the node secret. The secret itself is never stored.
    pub secret_hash: String,
    pub revoked: bool,
    pub hostname: String,
    pub os: String,
    pub cpu_cores: u32,
    pub total_memory_bytes: u64,
    pub created_ms: u64,
    // ---- live, not persisted ----
    pub cpu_usage_percent: f32,
    pub available_memory_bytes: u64,
    pub load_avg_1m: f64,
    pub last_seen: Instant,
    /// Jobs assigned to this node that it has not started yet.
    pub assigned: VecDeque<String>,
}

impl Node {
    pub fn is_alive(&self) -> bool {
        !self.revoked && self.last_seen.elapsed().as_secs() < DEAD_AFTER_SECS
    }
}

pub struct Job {
    pub argv: Vec<String>,
    pub timeout_secs: u32,
    pub env: HashMap<String, String>,
    pub retry: bool,
    pub attempts: u32,
    pub state: JobState,
    pub node_id: String,
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub error: String,
    pub input_blob: String,
    pub output_paths: Vec<String>,
    pub output_blob: String,
    pub submitted_ms: u64,
    pub started_ms: Option<u64>,
    pub finished_ms: Option<u64>,
}

pub struct JoinToken {
    pub expires_ms: u64,
    pub uses_left: u32,
}

/// "node-0007" / "job-0012" -> 7 / 12
pub fn id_num(id: &str) -> u64 {
    id.rsplit('-').next().and_then(|s| s.parse().ok()).unwrap_or(0)
}
