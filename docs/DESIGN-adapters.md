# Symbion design: core + workload adapters

**Status: mostly design.** Built so far (see README): joining, TLS, Round Robin, running a
command on a worker, failure handling, persistence, and (core feature **C1**, milestone M5)
file shipping, output return and live logs. Everything else here is still a plan: worker
capabilities, job groups, environment backends, donor controls and all adapters.

## 1. The idea in one paragraph

Symbion cannot cut an arbitrary program into pieces: it cannot see hidden state, shared
files or side effects, so it cannot know where a cut is safe. So it will not try.
Instead, Symbion has a small, reliable **core** (placement, file shipping, failures,
results) and a set of **adapters**, each of which understands exactly **one** kind of
workload and refuses anything outside it. Adapters are added one at a time, each with
tests and benchmarks, and stay marked *experimental* until proven.

## 2. Principles

1. **Declare, don't guess.** The job states its type. Symbion verifies that the cluster
   can run it; it does not try to infer parallelism from code.
2. **Wrap proven libraries** (gloo, NCCL, MPI) for synchronization. Symbion orchestrates;
   it does not reinvent gradient exchange.
3. **Refuse loudly.** A job that does not fit an adapter fails with a clear message, never
   with a quietly wrong result.
4. **Replaceable modules.** Schedulers, environment backends and adapters sit behind
   interfaces so that none of them is permanent.
5. **Measure honestly.** Every adapter ships a benchmark that includes the cases where
   distribution loses.

## 3. Architecture

```
                  +------------------ Symbion core ------------------+
 user / SDK --->  | job specs, file shipping, placement, failure      |  <--- workers
                  | handling, logs, results, capabilities             |       (agents)
                  +---------------------------------------------------+
                      ^             ^                 ^              ^
                 sweep adapter  inference adapter  data-parallel   pipeline
                    (A1)            (A2)            adapter (A3)    (research)
```

Mapping to the three layers in the original vision:

| Layer | Realistic implementation |
|---|---|
| **Workload Analyzer** | The job declares its type. The analyzer checks it against measured worker capabilities (cores, RAM, GPUs, backends, link speed) and rejects jobs that cannot fit. |
| **Partitioning Engine** | Provided by each adapter: a sweep becomes N tasks, a dataset becomes shards, a model becomes stages sized by each machine's measured capacity. |
| **Synchronization Engine** | Sweeps need none. Training adapters use an existing library; the core only provides *gang start* and a *rendezvous* (rank, peer addresses). |

## 4. Core: what must exist first

Adapters depend on these. They are the next milestones regardless of adapters.

| ID | Core feature | Why |
|---|---|---|
| C1 | **File shipping, outputs, live logs. (built in M5)** A job carries a packed folder (size cap, safe unpacking against path traversal), declares output paths, and streams logs. | Workers no longer need files pre-installed; results survive the job's temp folder. |
| C2 | **Worker capabilities and resource-aware placement.** Workers report OS, cores, RAM, GPUs, Python versions, available backends. Jobs state what they need. | Replaces blind Round Robin; prevents out-of-memory failures. |
| C3 | **Job groups.** Start N tasks together, fail or restart them as a unit, hand out ranks and peer addresses. | Needed only for training/pipeline adapters. |
| C4 | **Environment backends:** `native` (cached virtualenv built from a requirements file, keyed by hash) and `docker`. | Same environment everywhere; Docker also gives a real sandbox. |
| C5 | **Donor controls:** CPU/RAM caps, idle-only, quiet hours, low priority. | Makes borrowing someone's computer acceptable. |

## 5. Core interfaces (conceptual)

```text
JobSpec {
  name, files: BlobId, command,
  env:       { backend: native | docker, image?, python?, requirements? },
  resources: { cpus, memory, gpus? },
  timeout, retry: { max_attempts }, outputs: [path],
  group?: { id, size, rank }
}

WorkerCapabilities {
  os, arch, cores, memory, gpus: [{model, vram}],
  backends: [native, docker], pythons: [version], link_speed?
}

Adapter {
  name, status: experimental | stable
  validate(request, cluster)  -> Ok | Refusal(reason)      // "analyzer"
  partition(request, cluster) -> [JobSpec]                  // "partitioner"
  on_result(task, result)     -> Continue | Retry | Abort   // recovery policy
  finalize(results)           -> Output
}
```

Failure semantics apply to all adapters. Delivery is **at least once**: a task may run
twice after a worker loss, so tasks must be idempotent. Adapters declare whether they
can retry a single task or must restart the whole group.

## 6. Adapter A1: sweep (first, and the model for the others)

**Scope:** run one function over many independent inputs. Covers hyperparameter sweeps,
seeds, batch scoring, per-file processing and many independent prompts.

### 6.1 User-facing API (Python SDK, sketch)

```python
import symbion

results = symbion.map(
    "myproject.train:run",        # module:function inside the shipped folder
    items,                        # list of JSON-serializable inputs
    files="./myproject",
    env={"backend": "native", "requirements": "requirements.txt"},
    resources={"cpus": 2, "memory": "4GB"},
    timeout="30m",
    retries=2,
    on_error="raise",             # or "collect": return errors alongside results
)
```

CLI equivalent: `symbion map --func myproject.train:run --items items.json --files ./myproject`.

### 6.2 Decisions for v1 (chosen for reliability, not convenience)

- The function is referenced as `module:function` **inside the shipped folder**. No
  pickled closures, which break on any Python or library mismatch.
- Inputs and outputs must be **JSON-serializable** (or file paths in the job's output
  folder). Per-task payload cap: 10 MB in v1.
- A small runner on the worker loads the function, reads `input.json`, writes
  `output.json`, and exits with a clear code.
- Results are returned **in input order**.
- The SDK checks capabilities first. If no worker has a compatible Python and backend,
  it refuses before submitting anything.

### 6.3 Partitioning

One task per item, or per chunk of K items (`chunk=`) when items are small, so that
overhead does not dominate. Tasks are independent jobs under the core. Placement starts
as Round Robin; the planned improvement is **pull-based dispatch** (a worker takes the
next task when it is free), which balances uneven tasks and fast/slow machines without
any prediction.

### 6.4 Failure behaviour

- Worker lost: only that task is retried, up to `retries`, on another worker.
- Task raises: the traceback and stderr are attached to a `TaskFailed(index, ...)` error.
- `on_error="raise"` aborts remaining work; `"collect"` returns every result plus a list
  of errors.
- A coordinator restart does not lose the run (tasks and results are persisted).

### 6.5 Non-goals

Splitting a single function across machines, tasks that talk to each other or share
memory, interactive programs, closures and live objects, GPU scheduling.

### 6.6 Acceptance criteria

1. 1000 items across 3 workers complete with results in input order.
2. Killing a worker mid-run still completes every item, with no duplicates in the output.
3. For a deterministic function, results equal a plain local run.
4. A mismatched environment is refused with a clear message before anything runs.
5. A published benchmark table: local vs 1, 2, 3 workers, including **short tasks where
   overhead wins**, with a break-even estimate (task duration vs per-task overhead).

## 7. Later adapters (outlines only)

| Adapter | What it needs beyond A1 | Main risk |
|---|---|---|
| **A2 batch inference** (many prompts/files through one model) | Model caching per worker so the model is not reloaded per task; capability matching on RAM/VRAM | Model files are GBs; loading dominates unless cached |
| **A3 data-parallel training** (CPU first, PyTorch with gloo) | C3 job groups, rendezvous, worker-to-worker connections, checkpoint and restart | Gradient exchange cost: a ~25M-parameter model sends ~100 MB per step, so steps shorter than about a second get slower with more machines. Each step waits for the slowest machine |
| **A4 pipeline** (model stages on different machines) | C3, activation transfer between stages, memory-aware stage sizing | Latency per micro-batch; most useful when a model does not fit on one machine. Check what existing projects already do before building |

Tensor (intra-layer) parallelism is out of scope: it needs interconnects far faster than
ordinary networks.

## 8. Milestones

| Step | Content | Done when |
|---|---|---|
| 1 | **C1** file shipping, outputs, live logs | **Done (M5).** A job with a script and data folder runs on a worker that has neither, and its output files come back |
| 2 | **C2** capabilities and placement | A job needing 8 GB is never sent to a 4 GB machine |
| 3 | **A1** sweep adapter + Python SDK | Acceptance criteria 6.6 pass |
| 4 | **C4** `native` environments, then `docker` | The same job runs with identical results on two different machines |
| 5 | Benchmark suite | Published table with honest break-even analysis |
| 6 | **C3** job groups, then **A3** | Scaling efficiency measured on 2 to 3 machines |

Each step ends with a runnable demo, benchmark numbers and updated docs before the next
begins.

## 9. Risks and open questions

- **Per-task overhead.** Today a job pays up to ~1 s of polling delay plus a connection
  per submission. Workers should fetch the next task immediately after finishing one.
- **Security.** Shipping code to workers still runs it with the worker user's rights.
  Containers (C4) and donor controls (C5) matter before any machine you do not own joins.
- **Windows and Docker.** Docker Desktop is heavy on Windows; `native` environments must
  work well there.
- **Compiled/CUDA libraries** do not always install cleanly into a fresh virtualenv.
- **Build or integrate?** Ray and Dask already offer `map`. One option is an adapter that
  runs them on Symbion-managed workers. Evaluate this before writing A1 from scratch
  (not yet assessed).
- **Licence** (Apache-2.0 vs AGPL-3.0) is still undecided and should be settled before the
  first public release.
