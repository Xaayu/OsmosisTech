# Symbion

> Every computer gives. Every computer receives.

Symbion lets computers you own share idle CPU time. You start a **coordinator** on
one machine, **workers** join it, and `symbion run` sends a command (and, if you like,
a folder of files) to a worker, shows its output live, and brings result files back.

**Status: v0.1 (M5).** Linux first; Windows works for testing. Built for machines you
own and trust. Read [docs/SECURITY.md](docs/SECURITY.md) before connecting anyone
else's computer.

> **Jobs are not sandboxed.** A worker runs whatever the coordinator sends, with
> that user's full rights. Only join machines whose owners agree.

## Build

Prerequisites: a recent Rust toolchain (rustup), `protoc` (protobuf compiler), and a C
compiler / MSVC build tools (needed for SQLite and TLS).

```bash
# Ubuntu
sudo apt install -y build-essential protobuf-compiler
cargo build --release          # binary: target/release/symbion
```

Windows: install `protoc` (e.g. `winget install protobuf`, then open a new terminal),
then `cargo build --release` -> `target\release\symbion.exe`.

## Quick start (one machine, 3 terminals)

Terminal 1, the coordinator. Leave it running:

```bash
symbion coordinator start
```

On first start it creates a private CA, a TLS certificate, an admin token and a
database, then prints a **join code**:

```
Add a worker (this code is valid for 60 minutes, 10 uses):
  symbion join <this-machine-ip>:7777 --code SYM1.MIIB...long...
```

Terminal 2 (and 3...), a worker. Paste that command (use `127.0.0.1` locally):

```bash
symbion join 127.0.0.1:7777 --code SYM1.MIIB...
```

Terminal 4, you. On the coordinator machine nothing needs configuring:

```bash
symbion nodes
symbion run -- hostname
```

PowerShell users: write `.\target\release\symbion.exe` instead of `symbion`.
On Windows, `echo` and `dir` are cmd built-ins, so use `cmd /c echo hi`.

## Ship files, get results back

The worker does not need your script, data or any copy of your project. Ship a folder
with the job and name what you want back:

```bash
symbion run --files examples/hello-project --out results -- python main.py
symbion fetch job-0001 -o ./got        # unpacks results/answer.txt into ./got
```

What happens: the folder is packed (`.git`, `__pycache__`, `venv`, `.venv`, `node_modules`
and symlinks are left out), uploaded to the coordinator, and downloaded by the worker, which
unpacks it into a private temporary folder and runs your command **inside it** (so
`python main.py` and `./run.sh` work). When the job ends, the paths given with `--out`
are packed and sent back, and the temporary folder is deleted. Output files are returned
even if the job fails or times out, which helps debugging.

- Limits: 50 MB compressed per upload, 200 MB unpacked, 20,000 files.
- Workers keep downloaded archives for 24 h, so 100 jobs that ship the same folder
  download it once per worker.
- The job sees `SYMBION_JOB_ID` and `SYMBION_NODE_ID` in its environment.
- Python (or whatever you run) and its libraries must still be installed on the worker.
  Shipping files does not ship an environment.
- The job's own folder is temporary: anything you want to keep must be under an `--out` path.

## Live output

`symbion run` prints the job's output while it runs (about once a second, one complete
line at a time). For a job started with `--detach`, use `symbion logs -f JOB`.

## Using several machines

1. Coordinator machine: run `symbion coordinator start` and allow port **7777** through
   the firewall (Private networks).
2. Worker machine: copy `symbion` (one file), then
   `symbion join <coordinator-ip>:7777 --code <CODE>`. Workers connect *outwards*, so
   they need no open ports. The code is only needed the first time; the worker saves
   its identity and a later `symbion join <coordinator-ip>:7777` is enough.
3. Need another code? `symbion token new --ttl 30m --uses 1`.
4. Control the cluster from a different machine: copy `ca.pem` and the admin token from
   the coordinator's data directory, then use `--ca`, `--token` and `--coordinator`
   (or `SYMBION_CA`, `SYMBION_TOKEN`, `SYMBION_COORDINATOR`).

Several workers on one test PC all work; give each its own `--data-dir`.

## Commands

| Command | What it does |
|---|---|
| `symbion coordinator start [--listen ADDR] [--data-dir DIR]` | Run the hub |
| `symbion join ADDR [--code CODE] [--data-dir DIR]` | Run a worker |
| `symbion nodes` | Workers, their resources and queued/running jobs |
| `symbion run [--files PATH] [--out PATH]... [--timeout S] [--env K=V] [--retry] [--detach] -- CMD ARGS...` | Run a command on a worker, optionally shipping files and returning outputs |
| `symbion jobs` / `status ID` / `logs ID [-f]` | Inspect jobs; `-f` follows live output |
| `symbion fetch ID [-o DIR]` | Download the `--out` files of a finished job |
| `symbion cancel ID` | Cancel a queued or running job |
| `symbion token new [--ttl 1h] [--uses 1]` | New join code |
| `symbion revoke NODE_ID` | Cut a worker off immediately |

Notes on `run`: the command is an argument list, not a shell string (use `sh -c '...'` or
`cmd /c ...` for shell features); the program itself (python, bash, ...) must exist on the
worker; default timeout 60 s; output capped at 1 MB per stream; each worker runs one job at
a time.

## How it behaves

- **Scheduling:** strict Round Robin over alive workers. It ignores load and speed on
  purpose; it is the baseline for later schedulers.
- **Job states:** `QUEUED -> ASSIGNED -> RUNNING -> SUCCEEDED | FAILED | TIMED_OUT | LOST | CANCELLED`
- **Dead worker:** no heartbeat for 15 s. Jobs still queued on it are re-assigned. A job that
  was running becomes `LOST`, or with `--retry` runs once more on another worker (so
  it must be safe to run twice).
- **Coordinator restart or crash:** nodes, jobs and unfinished work are restored from
  SQLite (`symbion.db` in the data directory). Workers reconnect on their own.
- **Revoked worker:** its credentials stop working at once and it exits with a message.

## Where things are stored

| | Windows | Linux |
|---|---|---|
| Coordinator | `%LOCALAPPDATA%\symbion\coordinator` | `~/.local/share/symbion/coordinator` |
| Worker | `%LOCALAPPDATA%\symbion\agent` | `~/.local/share/symbion/agent` |

Coordinator: `ca.pem`, `server.pem`, `*.key`, `admin-token`, `symbion.db`, `blobs/` (shipped
and returned files). Worker: `ca.pem`, `node.creds`, `cache/` (downloaded archives). Treat `admin-token`, `*.key` and `node.creds` as secrets.

## Known limits

- No sandbox; no resource limits per job.
- If a worker process is hard-killed (`kill -9`, power loss), its job's process can keep
  running as an orphan on that machine.
- Output files come back only when a job ends; there is no per-file progress.
- Shipped files, results and job history are kept on the coordinator and never deleted
  automatically (unreferenced uploads are removed after 1 hour).
- Shipping files does not ship an environment: workers need Python and libraries installed.
- One coordinator, no failover. Not hardened for the open internet.

## Demo

`scripts/demo.sh` (Linux) and `scripts/demo.ps1` (Windows) start a throwaway cluster of
three workers, run jobs, kill a worker, and clean up after themselves.

## Layout

```
proto/symbion.proto          the API (source of truth)
crates/symbion-core          generated gRPC code, TLS client, safe archive packing, security helpers
crates/symbion-coordinator   registry, scheduler, SQLite, certificates, gRPC server
crates/symbion-agent         worker: heartbeats, polling, running jobs
crates/symbion-cli           the `symbion` binary
docs/SECURITY.md             threat model
scripts/                     demo scripts
examples/hello-project       a tiny project to try `--files` with
```

## Roadmap

- [x] M1: register, heartbeat, `symbion nodes`
- [x] M2: `symbion run` executes a command on a worker
- [x] M3: Round Robin, `LOST`, `--retry`, `cancel`, `jobs`
- [x] M4: TLS, expiring join codes, per-worker secrets, revocation, SQLite persistence
- [x] M5: ship files with a job, return output files, live logs (`--files`, `--out`, `fetch`, `logs -f`)
- [ ] M6: worker capabilities and resource-aware placement
- [ ] M7: sweep adapter + Python SDK (see docs/DESIGN-adapters.md)
- [ ] benchmark: N jobs on 1, 2, 3 machines, including where overhead wins
