//! SQLite persistence. The coordinator keeps a working copy in memory and writes
//! every change through to this database, so a restart (or crash) loses nothing.

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use symbion_core::proto::JobState;

use crate::model::{Job, JoinToken, Node};

pub struct Db {
    conn: Connection,
}

impl Db {
    pub fn open(path: &Path) -> Result<Db> {
        let conn = Connection::open(path)
            .with_context(|| format!("cannot open database {}", path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE IF NOT EXISTS nodes(
                id TEXT PRIMARY KEY, secret_hash TEXT NOT NULL, revoked INTEGER NOT NULL,
                hostname TEXT NOT NULL, os TEXT NOT NULL, cpu_cores INTEGER NOT NULL,
                total_memory_bytes INTEGER NOT NULL, created_ms INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, argv TEXT NOT NULL, timeout_secs INTEGER NOT NULL,
                env TEXT NOT NULL, retry INTEGER NOT NULL, attempts INTEGER NOT NULL,
                state INTEGER NOT NULL, node_id TEXT NOT NULL, exit_code INTEGER NOT NULL,
                stdout TEXT NOT NULL, stderr TEXT NOT NULL, error TEXT NOT NULL,
                submitted_ms INTEGER NOT NULL, started_ms INTEGER, finished_ms INTEGER,
                input_blob TEXT NOT NULL DEFAULT '', output_paths TEXT NOT NULL DEFAULT '[]',
                output_blob TEXT NOT NULL DEFAULT '');
             CREATE TABLE IF NOT EXISTS join_tokens(
                hash TEXT PRIMARY KEY, expires_ms INTEGER NOT NULL, uses_left INTEGER NOT NULL);",
        )?;
        // Databases created by older versions lack the file-shipping columns: add them.
        // (Errors are ignored on purpose: "duplicate column" means they already exist.)
        for ddl in [
            "ALTER TABLE jobs ADD COLUMN input_blob TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE jobs ADD COLUMN output_paths TEXT NOT NULL DEFAULT '[]'",
            "ALTER TABLE jobs ADD COLUMN output_blob TEXT NOT NULL DEFAULT ''",
        ] {
            let _ = conn.execute(ddl, []);
        }
        Ok(Db { conn })
    }

    pub fn begin(&self) {
        let _ = self.conn.execute_batch("BEGIN");
    }
    pub fn commit(&self) {
        let _ = self.conn.execute_batch("COMMIT");
    }

    pub fn save_node(&self, id: &str, n: &Node) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO nodes VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                id, n.secret_hash, n.revoked as i64, n.hostname, n.os,
                n.cpu_cores as i64, n.total_memory_bytes as i64, n.created_ms as i64
            ],
        )?;
        Ok(())
    }

    pub fn save_job(&self, id: &str, j: &Job) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO jobs VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
            params![
                id,
                serde_json::to_string(&j.argv)?,
                j.timeout_secs as i64,
                serde_json::to_string(&j.env)?,
                j.retry as i64,
                j.attempts as i64,
                j.state as i32,
                j.node_id,
                j.exit_code,
                j.stdout,
                j.stderr,
                j.error,
                j.submitted_ms as i64,
                j.started_ms.map(|v| v as i64),
                j.finished_ms.map(|v| v as i64),
                j.input_blob,
                serde_json::to_string(&j.output_paths)?,
                j.output_blob,
            ],
        )?;
        Ok(())
    }

    pub fn save_token(&self, hash: &str, t: &JoinToken) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO join_tokens VALUES (?1,?2,?3)",
            params![hash, t.expires_ms as i64, t.uses_left as i64],
        )?;
        Ok(())
    }

    pub fn load_nodes(&self) -> Result<HashMap<String, Node>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, secret_hash, revoked, hostname, os, cpu_cores, total_memory_bytes, created_ms FROM nodes",
        )?;
        let rows = stmt.query_map([], |r| {
            let total: i64 = r.get(6)?;
            Ok((
                r.get::<_, String>(0)?,
                Node {
                    secret_hash: r.get(1)?,
                    revoked: r.get::<_, i64>(2)? != 0,
                    hostname: r.get(3)?,
                    os: r.get(4)?,
                    cpu_cores: r.get::<_, i64>(5)? as u32,
                    total_memory_bytes: total as u64,
                    created_ms: r.get::<_, i64>(7)? as u64,
                    cpu_usage_percent: 0.0,
                    available_memory_bytes: total as u64,
                    load_avg_1m: 0.0,
                    // grace period: live workers heartbeat within 5s, dead ones expire in 15s
                    last_seen: Instant::now(),
                    assigned: Default::default(),
                },
            ))
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn load_jobs(&self) -> Result<Vec<(String, Job)>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, argv, timeout_secs, env, retry, attempts, state, node_id, exit_code,
                    stdout, stderr, error, submitted_ms, started_ms, finished_ms,
                    input_blob, output_paths, output_blob FROM jobs",
        )?;
        let rows = stmt.query_map([], |r| {
            let argv: String = r.get(1)?;
            let env: String = r.get(3)?;
            let state: i32 = r.get(6)?;
            let output_paths: String = r.get(16)?;
            Ok((
                r.get::<_, String>(0)?,
                Job {
                    argv: serde_json::from_str(&argv).unwrap_or_default(),
                    timeout_secs: r.get::<_, i64>(2)? as u32,
                    env: serde_json::from_str(&env).unwrap_or_default(),
                    retry: r.get::<_, i64>(4)? != 0,
                    attempts: r.get::<_, i64>(5)? as u32,
                    state: JobState::try_from(state).unwrap_or(JobState::Failed),
                    node_id: r.get(7)?,
                    exit_code: r.get(8)?,
                    stdout: r.get(9)?,
                    stderr: r.get(10)?,
                    error: r.get(11)?,
                    submitted_ms: r.get::<_, i64>(12)? as u64,
                    started_ms: r.get::<_, Option<i64>>(13)?.map(|v| v as u64),
                    finished_ms: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                    input_blob: r.get(15)?,
                    output_paths: serde_json::from_str(&output_paths).unwrap_or_default(),
                    output_blob: r.get(17)?,
                },
            ))
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn load_tokens(&self) -> Result<HashMap<String, JoinToken>> {
        let mut stmt = self.conn.prepare("SELECT hash, expires_ms, uses_left FROM join_tokens")?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                JoinToken {
                    expires_ms: r.get::<_, i64>(1)? as u64,
                    uses_left: r.get::<_, i64>(2)? as u32,
                },
            ))
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }
}
