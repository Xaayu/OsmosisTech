//! Shared code: generated gRPC types, security helpers, data-dir paths, TLS client.

pub mod archive;
pub mod blob;
pub mod conn;
pub mod paths;
pub mod security;

pub mod proto {
    tonic::include_proto!("symbion.v1");
}

/// How often agents send heartbeats.
pub const HEARTBEAT_INTERVAL_SECS: u32 = 5;
/// A node is considered dead after this many seconds without a heartbeat
/// (3 missed heartbeats).
pub const DEAD_AFTER_SECS: u64 = 15;
/// Default coordinator port.
pub const DEFAULT_PORT: u16 = 7777;

/// Default job timeout when the client doesn't specify one.
pub const DEFAULT_JOB_TIMEOUT_SECS: u32 = 60;
/// Longest timeout a job may request (24h).
pub const MAX_JOB_TIMEOUT_SECS: u32 = 24 * 60 * 60;
/// Max bytes of stdout / stderr kept per job.
pub const MAX_OUTPUT_BYTES: usize = 1024 * 1024;
/// How often an agent asks the coordinator for work.
pub const POLL_INTERVAL_MS: u64 = 1000;
