# Symbion security notes

Symbion lets one computer run commands on another. This is remote code execution *by
design*, so the question is who is allowed to ask. Read this before connecting a
machine that is not yours.

## Who can do what

| Credential | Held by | Allows |
|---|---|---|
| **Admin token** (`admin-token`) | You, the CLI | Everything: submit/cancel jobs, see output, create join codes, revoke workers |
| **Join code** (`SYM1.<ca>.<token>`) | A worker that is joining | Register ONE new worker, until it expires or its uses run out |
| **Node secret** (`node.creds`) | A worker | Heartbeat, ask for its own jobs, report results, nothing else |

Anyone with the **admin token** can run any command on every worker. Guard it like an
SSH private key.

## What is protected

- **Confidentiality and integrity on the network:** all traffic uses TLS (rustls).
  Workers and the CLI trust only the cluster's private CA, so a different server
  (even one with a valid public certificate) is rejected. The CA certificate travels
  inside the join code.
- **Secrets at rest:** the coordinator stores only SHA-256 hashes of node secrets and
  join tokens. Secrets are 128 to 256 bits from the OS random generator and are compared
  in constant time. Key and secret files are created with mode 600 on Unix.
- **Join codes expire** and have a use limit.
- **Revocation:** `symbion revoke NODE_ID` invalidates a worker's secret immediately.

## What is NOT protected (read this)

1. **No sandbox.** A job runs with the worker user's full rights. Only join machines
   whose owners know that the coordinator can run commands there. Run the worker as a
   dedicated low-privilege user if you can.
2. **A join code is a credential.** Anyone who sees it before it expires can add a
   worker (which then receives your jobs and their data). Send it over a channel you
   trust and keep `--ttl` short and `--uses` low.
3. **Jobs and their output are visible to the coordinator and its admin**, and stored in
   plain text in `symbion.db`. Do not run jobs that handle secrets on a machine you do
   not control.
4. **The coordinator host is the root of trust.** Whoever controls it controls every
   worker. Its data directory (CA key, admin token, database) must be protected.
5. **Not hardened for the open internet:** no rate limiting, no certificate rotation, no
   audit log. Use it on a home or lab network, or inside a VPN such as WireGuard or
   Tailscale.
6. **Hard-killed workers leave orphans:** if a worker is killed with SIGKILL or loses power
   mid-job, the job's process may keep running on that machine.
7. **`--retry` can run a job twice** (the first attempt may have partly run).

## File shipping (M5)

- Shipped files are **code and data that the worker will run and read**. The trust model is
  unchanged: the coordinator's admin can make a worker do anything its user can.
- Archives are unpacked defensively, on workers and on the machine that runs
  `symbion fetch`. Unpacking refuses paths that escape the target folder (`..`, absolute
  paths, drive letters), symlinks, hard links and special files, archives with more than
  20,000 entries, and anything that unpacks to more than 200 MB (including decompression
  bombs). This protects the admin from a malicious worker's output as well as workers from
  malicious input.
- A worker can download only the input files of the job it is currently running, and can
  upload files only for a job running on it. Everything is checked against the archive's
  SHA-256 id, and ids are validated before they are used as file names.
- Packing never follows symlinks, so a symlink in a project folder cannot pull in other
  files. (A running job can still read anything its user can, since there is no sandbox.)
- **Stored files are not encrypted** and stay on the coordinator (`blobs/`) and in the
  worker's cache for up to 24 h. Do not ship secrets to machines you do not control.
- Job history and returned files are never deleted automatically yet.

## Reporting problems

This is an early project. If you find a security problem, please report it privately to
the maintainer instead of opening a public issue.
