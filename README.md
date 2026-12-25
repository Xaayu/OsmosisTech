OsmosisTech

Making distributed computing more accessible.

OsmosisTech is an early-stage, open-source distributed-computing project written in Rust. It explores how multiple trusted computers can coordinate their available resources to execute workloads across a network.

The long-term goal is to make computing resources more accessible to developers and researchers by exploring ways to pool otherwise underutilized hardware, including CPU, RAM, and GPU resources for AI workloads.

We're looking for engineers who want to help solve the hard problems behind distributed computing.

«OsmosisTech is experimental software. The current prototype distributes command-line jobs across machines; it does not yet combine physical RAM into a shared memory space or support distributed LLM inference.»

---

Why OsmosisTech?

Access to powerful computing hardware remains a barrier for many developers and independent researchers. Cloud infrastructure can help, but it isn't always affordable or necessary for every experiment.

Many people already own computers with resources that sit idle for substantial periods.

OsmosisTech explores whether these resources can be coordinated to make more computing capacity useful and accessible.

The challenge isn't simply connecting computers. It's making distributed execution reliable, efficient, secure, and practical despite network latency, hardware differences, and machine failures.

Current Status

Early-stage research and development — v0.1

The current prototype focuses on the foundation needed for distributed execution.

Implemented

- Coordinator and worker architecture in Rust.
- gRPC communication using Protocol Buffers.
- Worker registration and heartbeat monitoring.
- Command execution on remote workers.
- Round-robin job scheduling.
- Job status tracking, cancellation, and optional retry.
- TLS-based communication and expiring worker join codes.
- SQLite-backed coordinator state.
- Transfer of project files to workers and retrieval of output files.
- Live job logs and multi-machine demonstration scripts.

See the source code and implementation details in this repository.

In development

- Resource-aware scheduling based on worker capabilities.
- Benchmarking execution across different numbers of machines.
- A Python SDK and workload adapters.
- Research into distributing AI inference and memory-intensive workloads.

Long-term research direction

- Better utilization of idle CPU, RAM, and GPU resources.
- Distributed AI inference and experimentation.
- Efficient workload partitioning across heterogeneous machines.
- Improved fault tolerance, security, and decentralized coordination.

These are goals, not claims about current functionality.

Architecture

At a high level, the current prototype works like this:

1. Coordinator: Maintains worker registration, job state, and scheduling.
2. Workers: Connect to the coordinator, report their availability, and execute assigned jobs.
3. Scheduler: Selects an available worker using round-robin scheduling.
4. Execution: Transfers required files when requested, runs the command, and collects output.
5. Result handling: Tracks job completion and makes output files available to the requester.

The current design uses a coordinator. Decentralized coordination is a possible future research direction.

Getting Started

Prerequisites

- Rust toolchain installed through "rustup".
- Protocol Buffers compiler ("protoc").
- A C compiler or the appropriate platform build tools.

On Ubuntu:

sudo apt update
sudo apt install -y build-essential protobuf-compiler

Clone and build:

git clone https://github.com/Xaayu/OsmosisTech.git
cd OsmosisTech
cargo build --release

The current executable is named "symbion".

Run a local test

Start the coordinator in one terminal:

symbion coordinator start

Use the generated join code to connect a worker in another terminal:

symbion join 127.0.0.1:7777 --code YOUR_JOIN_CODE

Check connected workers:

symbion nodes

Run a command:

symbion run -- hostname

For file transfer and output retrieval, see the examples and full command reference in the repository.

Important: These commands illustrate the current CLI. Follow the project's build instructions and security documentation before testing on additional machines.

Security

The current prototype is intended for machines whose owners trust one another.

- Jobs execute with the worker user's permissions.
- Jobs are not sandboxed.
- Per-job resource isolation and limits are not yet implemented.
- The coordinator remains a single point of failure.
- The system is not hardened for use on the public internet.

Do not connect untrusted machines or run commands from untrusted coordinators.

Read ""docs/SECURITY.md"" (docs/SECURITY.md) before connecting additional machines.

We're Looking for Contributors

OsmosisTech is being developed as an open-source project with the goal of making computing resources more accessible.

We're particularly interested in people who enjoy understanding systems deeply, challenging assumptions, and solving difficult engineering problems.

Areas where you can contribute

Distributed systems

- Failure detection and recovery.
- Scheduling and coordination.
- Network communication and synchronization.

Systems programming

- Rust, concurrency, process management, and resource accounting.
- Performance profiling and reliability testing.

ML systems

- GPU memory management.
- Distributed inference and model partitioning.
- Communication overhead and workload benchmarking.

Research and testing

- Reproducible experiments.
- Comparing distributed execution against single-machine baselines.
- Identifying workloads where distribution helps or hurts.

You don't need to work on every area. Focused contributions and critical architectural reviews are welcome.

How to get involved

1. Explore the code and current roadmap.
2. Open an issue to discuss a bug, design question, or experiment.
3. Explain your proposed approach before starting a large change.
4. Submit a focused pull request with tests and reproducible results.

Start with the repository's "Issues" (https://github.com/Xaayu/OsmosisTech/issues) and "Pull Requests" (https://github.com/Xaayu/OsmosisTech/pulls).

We're interested in thoughtful technical contributions, not just code volume.

Roadmap

- [x] Coordinator-worker communication.
- [x] Worker registration and heartbeat monitoring.
- [x] Remote command execution.
- [x] Initial job scheduling and lifecycle tracking.
- [x] Basic file transfer and result retrieval.
- [ ] Resource-aware scheduling.
- [ ] Reproducible multi-machine benchmarks.
- [ ] Python SDK and workload adapters.
- [ ] Experimental distributed AI workloads.
- [ ] Further security and fault-tolerance improvements.

The roadmap will evolve as experiments reveal what works and what doesn't.

Project Principles

- Open source: Make the implementation available for inspection and collaboration.
- Technical honesty: Clearly distinguish working features from research goals.
- Accessibility: Explore ways to make computing resources more useful to developers.
- Measured performance: Use benchmarks instead of assuming that distribution is always faster.
- Community-driven development: Welcome constructive criticism and meaningful contributions.

License

See the repository's "LICENSE" file for the applicable terms.

Join the Project

Repository: https://github.com/Xaayu/OsmosisTech

If distributed computing, Rust, or AI infrastructure interests you, explore the implementation, question the design, and help us find out what is technically possible.

OsmosisTech — exploring a more accessible future for computing.