# Symbion

> Every computer gives. Every computer receives.

Symbion lets computers you own share their idle resources. **v0.1 (M1)** is the
walking skeleton. **M2** added remote job execution. **M3** adds Round Robin scheduling,
failure handling (`LOST`, `--retry`) and `cancel`.

**Scope:** machines you own and trust, Linux first (Windows works for testing).

> **Security warning:** workers run whatever command the coordinator sends,
> with the agent user's full rights and **no sandbox**. There is no TLS yet and the
> cluster token is a shared secret sent in clear text. Only join machines whose
> owners agree, only on a network you trust, and never expose the coordinator to
> the internet. Sandboxing and TLS come in later milestones.

## Prerequisites (Ubuntu)

```bash
sudo apt install -y build-essential protobuf-compiler git
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh   # then restart your shell
```

Needs a recent Rust toolchain (1.80+ recommended).

## Build

```bash
cargo build --release
# binary: target/release/symbion
```

## Try it

Machine A (coordinator):

```bash
symbion coordinator start
# prints: symbion join <this-machine-ip>:7777 --token <TOKEN>
```

Machines B and C (workers):

```bash
symbion join <A-ip>:7777 --token <TOKEN>
```

Any machine:

```bash
symbion nodes --coordinator <A-ip>:7777
```

## Run a job on a worker (M2)

Set the coordinator and token once (or pass `--coordinator` / `--token` each time):

```bash
export SYMBION_COORDINATOR=<A-ip>:7777     # PowerShell: $env:SYMBION_COORDINATOR="<A-ip>:7777"
export SYMBION_TOKEN=<TOKEN>               # PowerShell: $env:SYMBION_TOKEN="<TOKEN>"

symbion run -- python hello.py             # waits, prints the worker's output, returns its exit code
symbion run --timeout 300 --env SEED=7 -- python train.py
symbion run --detach -- python long.py     # prints a job id and returns immediately
symbion status job-0001
symbion logs job-0001
symbion jobs                               # every job: state, node, exit code, time
symbion cancel job-0001                    # queued: instant; running: killed within ~5s
symbion run --retry -- python sweep.py     # if the worker dies, run once more elsewhere
```

Notes:

- The command is an argument list, **not** a shell string. For shell features use
  `sh -c '...'` on Linux or `cmd /c ...` on Windows (`echo`, `dir` etc. are cmd
  built-ins on Windows, so `symbion run -- cmd /c echo hi`).
- The program must already exist on the worker (nothing is uploaded yet).
- Jobs run in a temporary directory that is deleted afterwards.
- Each worker runs one job at a time; extra jobs wait in that worker's queue.
- Timeout (default 60s) kills the job. Output is capped at 1 MB per stream.
- Exit codes: job's own code on failure, 124 on timeout, 1 for other failures.
- If no worker is alive the job stays `QUEUED` until one joins.

Example output:

```
ID         HOST               STATUS CORES   CPU%  RAM free/total   LOAD  SEEN
node-0001  lab-pc-1           alive      8   3.1%   12.4/15.5  GB   0.21  2s ago
node-0002  laptop             DEAD       4   1.0%    5.1/7.6   GB   0.40  21s ago
```

Open TCP port 7777 on the coordinator machine. Workers only connect outbound.

## Behavior

- Heartbeat every 5s; a node is `DEAD` after 15s without one.
- If the coordinator restarts, agents notice and re-register automatically.
- Wrong join token: the agent exits with an error.
- State (nodes and jobs) is in memory; SQLite persistence comes in M4. Restarting the
  coordinator forgets all jobs (workers re-register by themselves).

## Scheduling and failures (M3)

- **Round Robin:** the coordinator assigns each job to the next *alive* node in
  order (node-0001, node-0002, ...). It deliberately ignores load and speed, so it
  makes a clean baseline for later schedulers. `symbion nodes` shows each node's
  `running/queued` jobs.
- **Job states:** `QUEUED -> ASSIGNED -> RUNNING -> SUCCEEDED | FAILED | TIMED_OUT | LOST | CANCELLED`
- **Dead node:** a node that sends no heartbeat for 15s is considered dead.
  - Jobs only *queued* on it go back to the queue and are re-assigned (they never ran).
  - A job that was *running* on it becomes `LOST`, or with `--retry` is re-queued
    once on another node (`TRY 2`). Your job must be safe to run twice, since the
    first attempt may have partly run.
- A worker that comes back after being declared dead keeps working; results for a
  job already marked `LOST` or `CANCELLED` are discarded.

### Quick spread test

```bash
# 3 workers joined, then:
for i in $(seq 1 30); do symbion run --detach -- echo job$i; done
symbion jobs     # expect 10 jobs on each node
```

PowerShell: `1..30 | ForEach-Object { symbion run --detach -- cmd /c echo job$_ }`


## Layout

```
proto/symbion.proto          API definition (source of truth)
crates/symbion-core          generated gRPC code + constants
crates/symbion-coordinator   node registry + gRPC server
crates/symbion-agent         registration + heartbeats
crates/symbion-cli           the `symbion` binary
```

## Roadmap

- [x] M1: register, heartbeat, `symbion nodes`
- [x] M2: `symbion run -- <cmd>` runs a job on a worker, returns output
- [x] M3: Round Robin across workers, `LOST` state, `--retry`, `cancel`, `jobs`
- [ ] M4: TLS, expiring join tokens, SQLite persistence
- [ ] M5: first benchmark (1 vs 2 vs 3 machines, including where overhead wins)
