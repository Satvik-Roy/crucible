# Crucible — Distributed Sandboxed AI Eval & DAG Execution Engine

Crucible is a fault-tolerant, PostgreSQL-backed distributed task orchestration engine designed for untrusted AI evaluations and multi-step DAG workflows. It pairs transactional `FOR UPDATE SKIP LOCKED` scheduling and monotonic `lease_epoch` fencing tokens with hardened sibling Docker / `setpgid` OS sandboxes, bounded UTF-8 log streaming over Server-Sent Events (SSE), and an embedded zero-build web console.

---

## Architecture

```mermaid
%%{init: {'flowchart': {'htmlLabels': false}}}%%
flowchart LR
    UI["Embedded Web Console (web/)"] -->|"REST + SSE + Last-Event-ID"| API["Control Plane API (cmd/api)"]
    CLI["Clients / CI / curl"] -->|"POST /v1/runs + Idempotency-Key"| API

    API -->|"ReaperLoop (FOR UPDATE SKIP LOCKED)"| PG[("PostgreSQL 16 (runs, tasks, task_edges, task_logs, workers)")]
    API -->|"Cursor Poll + SSE Stream"| PG

    PG -->|"LISTEN/NOTIFY crucible_tasks + SKIP LOCKED"| W1["Worker Pool 1 (cmd/worker)"]
    PG -->|"LISTEN/NOTIFY crucible_tasks + SKIP LOCKED"| W2["Worker Pool 2 (cmd/worker)"]

    W1 -->|"BoundedLogSink + Fenced Heartbeat (worker_id, lease_epoch)"| PG
    W2 -->|"BoundedLogSink + Fenced Heartbeat (worker_id, lease_epoch)"| PG

    W1 -->|"Docker Socket (/var/run/docker.sock)"| C1["Sibling Sandboxes (crucible.worker_id=worker-1)"]
    W2 -->|"Docker Socket (/var/run/docker.sock)"| C2["Sibling Sandboxes (crucible.worker_id=worker-2)"]
    W1 -->|"setpgid (-pgid SIGKILL)"| L1["Local Benchmark Processes"]
```

## Task State Machine

```mermaid
%%{init: {'flowchart': {'htmlLabels': false}}}%%
flowchart LR
    P["pending"] -->|"All parents succeeded (ORDER BY id ASC FOR UPDATE)"| R["ready"]
    R -->|"ClaimNextTask (SKIP LOCKED, lease_epoch++, attempt++)"| RUN["running"]
    RUN -->|"CompleteTaskSucceeded (fenced by worker_id + lease_epoch)"| S["succeeded"]
    RUN -->|"Retryable fail or ReapExpiredLeases (attempt < max_attempts)"| R
    RUN -->|"Exhausted retries or ReapExpiredLeases (attempt >= max_attempts)"| DLQ["dead_letter"]
    DLQ -->|"WITH RECURSIVE descendants cascade"| F["failed"]
    DLQ -->|"POST /v1/tasks/{id}/replay (lease_epoch++, max_attempts++)"| R
    F -->|"Parent DLQ task replayed"| P
```

---

## Quick Start

### 1-Command Full-Stack Deployment (API + Embedded UI + 2 Workers + Postgres)

```bash
docker compose up -d --build --wait
```

Open the embedded DAG & SSE log console at `http://127.0.0.1:8080`, or verify via CLI:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/v1/workers
curl -fsS -X POST http://127.0.0.1:8080/v1/runs \
  -H "Content-Type: application/json" \
  -d @examples/eval_diamond_dag.json
```

### Bare-Metal Development & Verification

```bash
make db-up
make lint
make test-integration
make build
```

Run the Playwright browser E2E suite against the live Compose stack (`http://127.0.0.1:8080`):

```bash
npm install
npx playwright install chromium-headless-shell
npm run test:e2e
```

Run the reproducible Go benchmarks (ensure background compose `api`/`worker-1`/`worker-2` are stopped so only benchmark workers claim tasks):

```bash
docker compose stop api worker-1 worker-2
make bench
docker compose up -d --wait
```

---

## Core Engineering Highlights

| Capability | Implementation Details | Source |
|---|---|---|
| **DAG Validation & Bounds** | Validates resource bounds (CPU, memory, PIDs, timeout, attempts), duplicate keys, missing parents, and cycle detection via Kahn's topological sort | [internal/domain/validate.go](internal/domain/validate.go) |
| **Fenced Task Dispatch** | Claims `ready` tasks filtered by worker `runtime` via `FOR UPDATE SKIP LOCKED`, increments `lease_epoch`, and fences heartbeats/completions on `(id, state='running', worker_id, lease_epoch)` returning `ErrLeaseLost` | [internal/store/dispatch.go](internal/store/dispatch.go) |
| **Deadlock-Free DAG Locking** | Diamond-DAG parent completions and `WITH RECURSIVE` DLQ failure cascades acquire row locks strictly in `ORDER BY id ASC FOR UPDATE`; `runs.status` updates lock the parent `runs` row first (`FOR UPDATE`) | [internal/store/dispatch.go](internal/store/dispatch.go), [internal/store/store.go](internal/store/store.go) |
| **Transactional Event Wakeup** | Emits `pg_notify('crucible_tasks', '')` inside committing transactions alongside a dedicated standalone `pgx.Connect` listener loop with reconnect backoff + fallback ticker | [internal/store/store.go](internal/store/store.go), [internal/worker/pool.go](internal/worker/pool.go) |
| **Fenced Lease Expiry & DLQ Replay** | `ReapExpiredLeases` sweeps expired leases with `FOR UPDATE SKIP LOCKED`, bumps `lease_epoch`, backs off or dead-letters; `ReplayDeadLetterTask` resets stale fields (`output_truncated = FALSE`) and restores `failed` descendants to `pending` | [internal/store/reaper.go](internal/store/reaper.go), [internal/store/replay.go](internal/store/replay.go) |
| **Hardened Sibling Docker Runtime** | Attaches `stdcopy` before `ContainerStart`, enforces `MemorySwap=Memory`, `NanoCPUs`, `PidsLimit`, `ReadonlyRootfs`, `/tmp` tmpfs (`noexec,nosuid,size=32m`), `CapDrop=ALL`, `no-new-privileges`, `NetworkMode=none`, and `crucible.worker_id`-scoped `CleanupOrphans` | [internal/sandbox/docker.go](internal/sandbox/docker.go) |
| **Bounded UTF-8 Log Pipeline** | Atomic byte-capped sink (`256 KiB` default) strips Postgres-illegal `0x00` NUL bytes, normalizes invalid UTF-8, emits a single `system` truncation notice, and drains excess stdout/stderr to `io.Discard` without deadlocking containers | [internal/sandbox/logwriter.go](internal/sandbox/logwriter.go) |
| **HTTP/SSE Control Plane & UI** | Stdlib Go 1.22+ `ServeMux` with 1 MiB body limit, `WriteTimeout: 0`, `http.ResponseController` deadline clearing + flush, `Last-Event-ID` SSE resume with post-terminal drain, and embedded `//go:embed` web UI | [internal/api/server.go](internal/api/server.go), [internal/api/handlers_logs.go](internal/api/handlers_logs.go), [web/app.js](web/app.js) |

---

## Candid Engineering Tradeoffs, Failure Modes & 100x Scaling Limits

1. **PostgreSQL `SKIP LOCKED` + `LISTEN/NOTIFY` vs. Sharded Queue (NATS JetStream / Kafka):**
   Postgres gives Crucible single-transaction atomicity across DAG edges, idempotency keys, lease claims, and run-completion state transitions—eliminating dual-write drift between a broker and a state DB. On this 12-core workstation, throughput plateaus around **~848 tasks/s** (`c=16–32`) due to MVCC tuple churn, WAL fsync latency, and single-writer index contention on `tasks`. Scaling 100x (~85k tasks/s) requires partitioning hot dispatch queues into shard-scoped brokers (NATS JetStream or Kafka partitions) while keeping Postgres solely for durable DAG metadata and coarse checkpoints.
2. **Sibling Docker Containers (`/var/run/docker.sock`) vs. Firecracker / gVisor:**
   Mounting the host Docker socket avoids privileged DinD and gives sub-second startup (`~195–274 ms` p50 single-container lifecycle) with strict cgroup v2 (`MemorySwap=Memory`, `PidsLimit`), dropped capabilities, read-only rootfs, and network isolation (`--network=none`). However, sibling containers still share the host Linux kernel syscall surface, and granting a worker container access to `/var/run/docker.sock` is host-root-equivalent if the worker binary itself is compromised. For hostile multi-tenant workloads at scale, the `sandbox.Runtime` interface should be backed by hardware-virtualized Firecracker microVMs or gVisor (`runsc`).
3. **`READ COMMITTED` Run-Completion & Diamond-DAG Lock Ordering:**
   Under Postgres `READ COMMITTED`, two concurrent leaf completions checking `COUNT(*) FILTER (WHERE state IN (...))` would suffer write skew and leave a finished run stuck in `running`. Crucible resolves this by locking the parent `runs` row (`SELECT id FROM runs WHERE id = $1 FOR UPDATE`) before counting non-terminal tasks, and ordering child/descendant task locks strictly by `ORDER BY id ASC FOR UPDATE`. This prevents deadlocks and missed completions, but intentionally serializes terminal completion transactions per run—which becomes a bottleneck for ultra-wide fan-in DAGs (thousands of siblings converging onto one join node).
4. **At-Least-Once Fenced Execution vs. External Side-Effect Idempotency:**
   Monotonic `lease_epoch` fencing prevents a network-partitioned or paused zombie worker from corrupting Crucible's internal state after lease expiry (`ErrLeaseLost`). However, if a worker receives `SIGKILL` mid-task after its sandbox already hit an external webhook or LLM provider (when `network_disabled: false`), the reaped retry creates an at-least-once external execution. Downstream side effects outside Crucible's state machine must supply their own idempotency keys.
5. **In-Postgres Bounded `task_logs` vs. Object Storage / Loki:**
   Persisting log chunks directly in `task_logs` enables unified cursor pagination and gap-free SSE `Last-Event-ID` resume without another stateful dependency, protected from OOM/TOAST runaway by the `256 KiB` per-attempt cap. At 100x sustained fleet concurrency, high-frequency log writes bloat `task_logs` B-tree indexes and `autovacuum` I/O; production scale would stream chunks to S3/Loki and retain only log pointers in Postgres.

---

## Directly Measured Benchmarks, Containment & Footprint

All benchmarks and container metrics below were executed directly on this machine:
- **Host:** `12th Gen Intel(R) Core(TM) i5-1235U` (12 logical CPUs, `x86_64`)
- **Stack:** Go `1.26.8`, PostgreSQL `16-alpine` (host port `5433`), Docker Engine `29.1.3`

### 1. Scheduler Throughput & Dispatch Latency (`benchmarks/bench_scheduler`)

250 × 4-node diamond DAGs (`1,000` tasks total per concurrency level) running `/bin/true` via `LocalRuntime` (`make bench-scheduler`):

| Concurrency | Duration (s) | Throughput (tasks/s) | Throughput (DAGs/s) | Dispatch p50 (ms) | Dispatch p95 (ms) | Dispatch p99 (ms) | Duplicates | Deadlocks |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.75 | 210.35 | 52.59 | 1556.63 | 2228.80 | 2285.29 | 0 | 0 |
| 4 | 1.44 | 694.68 | 173.67 | 426.54 | 546.88 | 556.03 | 0 | 0 |
| 16 | 1.18 | 847.60 | 211.90 | 229.76 | 322.34 | 328.34 | 0 | 0 |
| 32 | 1.20 | 835.66 | 208.92 | 24.69 | 43.50 | 54.98 | 0 | 0 |

### 2. Docker Sibling Sandbox Lifecycle (`benchmarks/bench_sandbox`)

Full `create + attach + start + wait + inspect + remove` lifecycle across 24 warm runs per `(image, concurrency)` (`make bench-sandbox`):

| Image | Concurrency | Duration (s) | Throughput (sandboxes/s) | p50 (ms) | p95 (ms) | p99 (ms) | Leftover Containers |
|---|---:|---:|---:|---:|---:|---:|---:|
| `alpine:3.20` | 1 | 4.65 | 5.16 | 194.81 | 228.51 | 266.55 | 0 |
| `alpine:3.20` | 4 | 1.76 | 13.65 | 267.35 | 367.63 | 372.20 | 0 |
| `alpine:3.20` | 8 | 1.37 | 17.58 | 413.94 | 497.72 | 503.46 | 0 |
| `python:3.12-alpine` | 1 | 6.79 | 3.53 | 274.26 | 341.57 | 373.98 | 0 |
| `python:3.12-alpine` | 4 | 2.42 | 9.91 | 388.22 | 481.24 | 485.34 | 0 |
| `python:3.12-alpine` | 8 | 1.78 | 13.48 | 521.31 | 639.64 | 650.43 | 0 |

### 3. `SIGKILL` Worker Crash & Lease-Reaper Recovery (`benchmarks/bench_chaos`)

Two live `bin/crucible-worker` OS processes (`chaos-w1`, `chaos-w2`, `LEASE_TTL_MS=1500`, `HEARTBEAT_INTERVAL_MS=400`) + `ReaperLoop` (`REAPER_INTERVAL_MS=250`) executing 3 × 4-node Docker diamond DAGs (`12` tasks, ~1.5s work each) with `SIGKILL` delivered to `chaos-w1` while holding active running tasks (`make bench-chaos`):

| Killed Worker | Survivor | Active Tasks Killed | Reaped Leases | Max Observed Epoch | Time-to-Reap (ms) | Full Recovery Latency (s) | Runs Succeeded | Tasks Succeeded | Orphans Cleaned | Leftover Containers |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `chaos-w1` | `chaos-w2` | 1 | 1 | 3 | 1691.89 | 11.70 | 3/3 | 12/12 | 1 | 0 |

### 4. Adversarial Containment & Isolation Matrix

Verified against real Docker Engine cgroups (`TestDockerAdversarial_*`, `TestDockerCleanupOrphans_WorkerIsolationNoFratricide`, and live Playwright E2E suite):

| Scenario | Enforcement Mechanism | Observed Outcome |
|---|---|---|
| **Memory Exhaustion (`64 MiB` alloc in `32 MiB` sandbox)** | `Memory=32MB`, `MemorySwap=Memory` | Cgroup OOM-killed (`exit_code=137`, `state=dead_letter`) |
| **Fork Bomb (`64` forks, `PIDsLimit=16`)** | Kernel `pids` cgroup + timeout kill | Contained (`state=dead_letter`, `exit_code=1`) |
| **2 MiB Stdout + `0x00` NUL Flood** | `BoundedLogSink` atomic byte cap + UTF-8 sanitizer | `output_truncated=true`, zero NUL bytes persisted, single `system` notice |
| **Network Exfiltration (`1.1.1.1:80`)** | `NetworkMode="none"`, `NetworkDisabled=true` | Socket blocked (`state=dead_letter`, `exit_code=1`) |
| **Subshell Timeout (`sleep 25` subshell)** | Docker `SIGKILL`; Local `-pgid` `SIGKILL` | Entire process group killed cleanly; 0 orphaned processes |
| **Cross-Worker Orphan Sweep** | `CleanupOrphans` strict `(crucible.managed=true, crucible.worker_id)` filter | Sweeping `worker-2` removes 100% of `worker-2` orphans while leaving `worker-1` live containers untouched |

### 5. Container Image Footprint

Built via multi-stage Alpine [Dockerfile](Dockerfile) (`CGO_ENABLED=0`):

| Image | Base | User | Measured Size (`docker images`) |
|---|---|---|---:|
| `crucible-api:latest` | `alpine:3.20` | `crucible` (non-root) | `19MB` |
| `crucible-worker:latest` | `alpine:3.20` | `root` (Docker socket access) | `19.8MB` |
