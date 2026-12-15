# Crucible — Distributed Sandboxed AI Eval & DAG Execution Engine

[![CI](https://github.com/Satvik-Roy/crucible/actions/workflows/ci.yml/badge.svg)](https://github.com/Satvik-Roy/crucible/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Crucible is a fault-tolerant, PostgreSQL-backed distributed task orchestration engine designed for untrusted AI evaluations and multi-step DAG workflows. It pairs transactional `FOR UPDATE SKIP LOCKED` scheduling, strict global `runs -> tasks -> task_artifacts` deadlock-free lock ordering, and monotonic `lease_epoch` fencing across heartbeats, completions, log writes, cancellation, and content-addressed DAG artifact handoffs with hardened sibling Docker / `setpgid` OS sandboxes, bounded UTF-8 Server-Sent Events (SSE), and an embedded Swiss-Blueprint web console.

![Crucible Architecture Blueprint](docs/crucible-banner.png)

---

## Live Console Demo

![Crucible Live Console Demo](docs/crucible-demo.gif)

---

## Architecture

```mermaid
%%{init: {'flowchart': {'htmlLabels': false}}}%%
flowchart LR
    UI["Swiss-Blueprint Console (web/embed.go)"] -->|"REST + SSE + Gantt + Artifacts"| API["Control Plane API (cmd/api)"]
    CLI["Clients / CI / curl"] -->|"POST /v1/runs, /cancel, /chaos"| API

    API -->|"ReaperLoop (runs SKIP LOCKED -> tasks)"| PG[("PostgreSQL 16 (runs, tasks, task_edges, task_logs, task_artifacts, workers)")]
    API -->|"Cursor Poll + SSE Stream + Diagnostics"| PG

    PG -->|"LISTEN crucible_tasks / crucible_cancel / crucible_chaos"| W1["Worker Pool 1 (cmd/worker)"]
    PG -->|"LISTEN crucible_tasks / crucible_cancel / crucible_chaos"| W2["Worker Pool 2 (cmd/worker)"]

    W1 -->|"Fenced Heartbeat, Logs, Timing & Artifacts (worker_id, lease_epoch)"| PG
    W2 -->|"Fenced Heartbeat, Logs, Timing & Artifacts (worker_id, lease_epoch)"| PG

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
    RUN -->|"CompleteTaskSucceeded (fenced by worker_id + lease_epoch, commits task_artifacts)"| S["succeeded"]
    RUN -->|"Retryable fail or ReapExpiredLeases (attempt < max_attempts)"| R
    RUN -->|"Exhausted retries or ReapExpiredLeases (attempt >= max_attempts)"| DLQ["dead_letter"]
    DLQ -->|"WITH RECURSIVE descendants cascade"| F["failed"]
    DLQ -->|"POST /v1/tasks/{id}/replay (lease_epoch++, max_attempts++)"| R
    F -->|"Parent DLQ task replayed"| P
    P -->|"POST /v1/runs/{id}/cancel"| CAN["cancelled"]
    R -->|"POST /v1/runs/{id}/cancel"| CAN
    RUN -->|"POST /v1/runs/{id}/cancel + pg_notify crucible_cancel"| CAN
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
| **Fenced Task Dispatch & Logs** | Claims `ready` tasks filtered by worker `runtime` via `FOR UPDATE SKIP LOCKED`, increments `lease_epoch`, fences heartbeats, completions, and single-statement CTE `task_logs` inserts on `(id, state='running', worker_id, lease_epoch)` returning `ErrLeaseLost`, and immediately cancels zombie containers on lease loss | [internal/store/dispatch.go](internal/store/dispatch.go), [internal/store/logs.go](internal/store/logs.go) |
| **Content-Addressed Artifact Handoff** | Extracts `__CRUCIBLE_ARTIFACT__=` lines in `O(64 KiB)` peak memory, validates/canonicalizes JSON + SHA-256 (`<= 64 KiB` per task, `<= 96 KiB` combined child inputs), persists `task_artifacts` atomically inside `CompleteTaskSucceeded`, and injects direct parent outputs via tamper-resistant `CRUCIBLE_INPUTS_JSON` + `CRUCIBLE_INPUT_PROVENANCE_JSON` | [internal/domain/artifact.go](internal/domain/artifact.go), [internal/sandbox/artifact_extractor.go](internal/sandbox/artifact_extractor.go), [internal/store/artifacts.go](internal/store/artifacts.go) |
| **Deadlock-Free DAG Locking** | Enforces strict global `runs (ORDER BY id ASC) -> tasks (ORDER BY id ASC) -> task_artifacts` row-lock ordering across completions, cascades, reaping, replays, and cancellation (`0` Postgres `40P01` deadlocks under stress) | [internal/store/dispatch.go](internal/store/dispatch.go), [internal/store/cancel.go](internal/store/cancel.go) |
| **Cluster-Wide Run Cancellation** | `POST /v1/runs/{id}/cancel` cancels all non-terminal tasks under `runs -> tasks` locks, increments `lease_epoch`, and emits `pg_notify('crucible_cancel', runID)` over `worker.Pool`'s multiplexed listener for immediate cross-worker preemption | [internal/store/cancel.go](internal/store/cancel.go), [internal/worker/pool.go](internal/worker/pool.go), [internal/api/handlers_runs.go](internal/api/handlers_runs.go) |
| **Phase Timing, Diagnostics & Chaos Lab** | Tracks persisted `claimed_at` / `container_started_at` via `WithOnContainerStarted` + fenced `MarkTaskContainerStarted`, computes `ComputeTaskTiming` & `ClassifyTaskDiagnostic`, and gates opt-in `POST /v1/chaos/workers/{id}/crash` behind `ENABLE_CHAOS_API` (default `false`) + injectable `OnChaosCrash` | [internal/domain/diagnostics.go](internal/domain/diagnostics.go), [internal/config/config.go](internal/config/config.go), [internal/api/handlers_ops.go](internal/api/handlers_ops.go) |
| **Transactional Event Wakeup** | Multiplexes `LISTEN crucible_tasks`, `LISTEN crucible_cancel`, and (when opted in) `LISTEN crucible_chaos` onto one standalone `pgx.Connect` loop per worker with reconnect reconciliation + fallback ticker | [internal/store/store.go](internal/store/store.go), [internal/worker/pool.go](internal/worker/pool.go) |
| **Fenced Lease Expiry & DLQ Replay** | `ReapExpiredLeases` sweeps expired leases with `FOR UPDATE SKIP LOCKED`, bumps `lease_epoch`, backs off or dead-letters; `ReplayDeadLetterTask` resets stale fields (`output_truncated = FALSE`) and restores `failed` descendants to `pending` while preserving parent `task_artifacts` | [internal/store/reaper.go](internal/store/reaper.go), [internal/store/replay.go](internal/store/replay.go) |
| **Hardened Sibling Docker Runtime** | Attaches `stdcopy` before `ContainerStart`, enforces `MemorySwap=Memory`, `NanoCPUs`, `PidsLimit`, `ReadonlyRootfs`, `/tmp` tmpfs (`noexec,nosuid,size=32m`), `CapDrop=ALL`, `no-new-privileges`, `NetworkMode=none`, and `crucible.worker_id`-scoped `CleanupOrphans` | [internal/sandbox/docker.go](internal/sandbox/docker.go) |
| **Bounded UTF-8 Log Pipeline** | Atomic byte-capped sink (`256 KiB` default) strips Postgres-illegal `0x00` NUL bytes, normalizes invalid UTF-8, emits a single `system` truncation notice, triggers zombie cancellation on `ErrLeaseLost`, and drains excess stdout/stderr to `io.Discard` | [internal/sandbox/logwriter.go](internal/sandbox/logwriter.go) |
| **HTTP/SSE Control Plane & Swiss-Blueprint UI** | Stdlib Go 1.22+ `ServeMux` with 1 MiB body limit, `WriteTimeout: 0`, `Last-Event-ID` SSE resume, `GET /v1/tasks/{id}/artifact`, `POST /v1/runs/{id}/cancel`, and embedded zero-build UI (`Industrial Charcoal` / `Warm Paper` themes, topological SVG DAG with artifact flow pulses, real millisecond Gantt waterfall, Container Security Spec strip, `Cmd/Ctrl+K` palette) | [internal/api/server.go](internal/api/server.go), [internal/api/handlers_logs.go](internal/api/handlers_logs.go), [web/embed.go](web/embed.go), [web/app.js](web/app.js) |

---

## Guarantees, Threat Model & Verification Boundaries

| Surface | What Crucible Enforces & Guarantees | What Lies Outside Crucible's Boundary |
|---|---|---|
| **State & Zombie Fencing** | Monotonic `lease_epoch` is checked atomically in Postgres for heartbeats, `task_logs` CTE inserts, `task_artifacts` commits, and terminal transitions (`ErrLeaseLost`). `BoundedLogSink` cancels `execCtx` via `WithOnLeaseLost` on first stale log flush (`<= LOG_FLUSH_INTERVAL_MS`). | External side effects (webhooks, third-party APIs when `network_disabled: false`) triggered before `lease_ttl` expires or before a `SIGKILL` crash execute at-least-once and require caller idempotency keys. |
| **Parent-to-Child Artifact Handoff** | Artifacts are canonicalized JSON (`<= 64 KiB` per task) addressed by `sha256_hex`, extracted incrementally in `O(64 KiB)` peak RAM, persisted transactionally on completion, scoped strictly to direct `task_edges` parents (`ORDER BY parent.task_key ASC`), and injected via `CRUCIBLE_INPUTS_JSON` (`<= 96 KiB` combined cap) and `CRUCIBLE_INPUT_PROVENANCE_JSON` after task `Env` (blocking spoofing). | Designed for structured JSON verdicts, metrics, and provenance metadata—not large model weights, raw datasets, or multi-MB binaries (intentionally rejected to protect Postgres TOAST/heap). Large blobs belong in S3/CAS with signed URI references inside the artifact JSON. |
| **Sandbox Container Isolation** | Each Docker task runs with `MemorySwap=Memory`, `NanoCPUs`, `PidsLimit`, `CapDrop=["ALL"]`, `no-new-privileges`, `ReadonlyRootfs`, bounded `32m` `/tmp` tmpfs (`noexec,nosuid`), and `NetworkMode="none"` by default. `CleanupOrphans` strictly scopes to `crucible.worker_id` to prevent cross-worker fratricide. | Sibling containers share the host Linux kernel syscall surface, and worker processes holding `/var/run/docker.sock` have host-root-equivalent Docker API privilege. Hostile untrusted multi-tenancy should swap [internal/sandbox/runtime.go](internal/sandbox/runtime.go) to Firecracker microVMs or gVisor (`runsc`). |
| **Verification Scope** | All state transitions, race safety (`go test -race`), real Docker cgroup containment (OOM 137, fork bomb, stdout flood, blocked network), zombie log/artifact rejection, and browser DAG/SSE/provenance flows are directly executed against live PostgreSQL 16 + Docker Engine + headless Chromium. | Integration suites require a reachable PostgreSQL 16 instance (`DATABASE_URL`) and Docker daemon; `make test-unit` covers pure Go logic without external daemons. |

---

## Candid Engineering Tradeoffs, Failure Modes & 100x Scaling Limits

1. **PostgreSQL `SKIP LOCKED` + `LISTEN/NOTIFY` vs. Sharded Queue (NATS JetStream / Kafka):**
   Postgres gives Crucible single-transaction atomicity across DAG edges, idempotency keys, lease claims, canonicalized artifacts, cancellation, and run-completion state transitions—eliminating dual-write drift between a broker and a state DB. On this 12-core workstation, throughput plateaus around **~1,027 tasks/s** (`c=32`; `1,000.39–1,026.66 tasks/s` across `c=16–32`) due to MVCC tuple churn, WAL fsync latency, and single-writer index contention on `tasks`. Scaling 100x (~100k tasks/s) requires partitioning hot dispatch queues into shard-scoped brokers (NATS JetStream or Kafka partitions) while keeping Postgres solely for durable DAG metadata and coarse checkpoints.
2. **Sibling Docker Containers (`/var/run/docker.sock`) vs. Firecracker / gVisor:**
   Mounting the host Docker socket avoids privileged DinD and gives sub-second startup (`~112.83–176.28 ms` p50 single-container lifecycle) with strict cgroup v2 (`MemorySwap=Memory`, `PidsLimit`), dropped capabilities, read-only rootfs, and network isolation (`--network=none`). For hostile multi-tenant workloads at scale, the `sandbox.Runtime` interface should be backed by hardware-virtualized Firecracker microVMs or gVisor (`runsc`).
3. **`READ COMMITTED` Run-Completion & Global `runs -> tasks -> task_artifacts` Lock Ordering:**
   Under Postgres `READ COMMITTED`, two concurrent leaf completions checking `COUNT(*) FILTER (WHERE state IN (...))` would suffer write skew and leave a finished run stuck in `running`. Crucible resolves this by enforcing a strict global lock hierarchy (`runs` `ORDER BY id ASC FOR UPDATE` -> `tasks` `ORDER BY id ASC FOR UPDATE` -> `task_artifacts`) before counting non-terminal tasks or cascading state changes. This prevents deadlocks (`0` observed `40P01` errors) and missed completions, but intentionally serializes terminal completion transactions per run—which becomes a bottleneck for ultra-wide fan-in DAGs (thousands of siblings converging onto one join node).
4. **In-Postgres Bounded `task_logs` & `task_artifacts` vs. Object Storage / Loki:**
   Persisting log chunks (`256 KiB`/attempt cap) and structured JSON artifacts (`64 KiB`/task cap) directly in Postgres enables gap-free SSE `Last-Event-ID` resume and atomic DAG provenance without extra infrastructure. At 100x sustained fleet concurrency, high-frequency log writes bloat B-tree indexes and `autovacuum` I/O; production scale would stream chunks to S3/Loki and retain only SHA-256 pointers in Postgres.

---

## Directly Measured Benchmarks, Containment & Footprint

> **Benchmark Environment & Portability Conditions:**
> - **Host & Runtime:** `12th Gen Intel(R) Core(TM) i5-1235U` (12 logical CPUs, `x86_64`), Linux `cgroup2fs` (cgroup v2), Docker Engine `29.1.3`, Go `1.26.8`.
> - **Warm Cache & Database Conditions:** Warm local image cache (`alpine:3.20` and `python:3.12-alpine` pre-pulled) and standalone `postgres:16-alpine` container on loopback (`5433`, `synchronous_commit=on`, Compose `api`/`worker-1`/`worker-2` stopped during `bench-scheduler` and `bench-chaos`).
> - **Portability Note:** Absolute throughput and dispatch/container latencies vary substantially with host vCPU count, cgroup configurations, and local NVMe vs. virtualized disk `fsync` latency.

### 1. Scheduler Throughput & Dispatch Latency (`benchmarks/bench_scheduler`)

250 × 4-node diamond DAGs (`1,000` tasks total per concurrency level) running `/bin/true` via `LocalRuntime` (`make bench-scheduler`):

| Concurrency | Duration (s) | Throughput (tasks/s) | Throughput (DAGs/s) | Dispatch p50 (ms) | Dispatch p95 (ms) | Dispatch p99 (ms) | Duplicates | Deadlocks |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6.88 | 145.39 | 36.35 | 2279.85 | 3204.29 | 3335.88 | 0 | 0 |
| 4 | 1.80 | 556.92 | 139.23 | 550.87 | 713.88 | 726.99 | 0 | 0 |
| 16 | 1.00 | 1000.39 | 250.10 | 190.51 | 221.05 | 223.37 | 0 | 0 |
| 32 | 0.97 | 1026.66 | 256.66 | 26.55 | 34.37 | 38.50 | 0 | 0 |

### 2. Docker Sibling Sandbox Lifecycle (`benchmarks/bench_sandbox`)

Full `create + attach + start + wait + inspect + remove` lifecycle across 24 warm runs per `(image, concurrency)` (`make bench-sandbox`):

| Image | Concurrency | Duration (s) | Throughput (sandboxes/s) | p50 (ms) | p95 (ms) | p99 (ms) | Leftover Containers |
|---|---:|---:|---:|---:|---:|---:|---:|
| `alpine:3.20` | 1 | 3.03 | 7.91 | 112.83 | 205.73 | 210.60 | 0 |
| `alpine:3.20` | 4 | 0.89 | 26.92 | 128.16 | 214.62 | 225.33 | 0 |
| `alpine:3.20` | 8 | 0.58 | 41.06 | 171.46 | 236.21 | 239.72 | 0 |
| `python:3.12-alpine` | 1 | 4.30 | 5.58 | 176.28 | 234.33 | 272.13 | 0 |
| `python:3.12-alpine` | 4 | 1.21 | 19.82 | 198.54 | 254.98 | 264.88 | 0 |
| `python:3.12-alpine` | 8 | 0.94 | 25.56 | 285.92 | 345.23 | 356.69 | 0 |

### 3. `SIGKILL` Worker Crash & Lease-Reaper Recovery (`benchmarks/bench_chaos`)

Two live `bin/crucible-worker` OS processes (`chaos-w1`, `chaos-w2`, `LEASE_TTL_MS=1500`, `HEARTBEAT_INTERVAL_MS=400`) + `ReaperLoop` (`REAPER_INTERVAL_MS=250`) executing 3 × 4-node Docker diamond DAGs (`12` tasks, ~1.5s work each) with `SIGKILL` delivered to `chaos-w1` while holding an active running task (`make bench-chaos`):

| Killed Worker | Survivor | Active Tasks Killed | Reaped Leases | Max Observed Epoch | Time-to-Reap (ms) | Full Recovery Latency (s) | Runs Succeeded | Tasks Succeeded | Orphans Cleaned | Leftover Containers |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `chaos-w1` | `chaos-w2` | 1 | 1 | 3 | 1694.39 | 11.59 | 3/3 | 12/12 | 0 | 0 |

### 4. Adversarial Containment, Cancellation, Fencing & Failover Matrix

Verified against real Docker Engine cgroups and PostgreSQL 16 (`go test -v -race -count=1 ./...` across 48 top-level tests + Compose chaos failover + Playwright E2E):

| Scenario | Enforcement Mechanism | Observed Outcome |
|---|---|---|
| **Memory Exhaustion (`64 MiB` alloc in `32 MiB` sandbox)** | `Memory=32MB`, `MemorySwap=Memory` | Cgroup OOM-killed (`exit_code=137`, `state=dead_letter`, `OOM_KILLED` diagnostic) |
| **Fork Bomb (`64` forks, `PIDsLimit=16`)** | Kernel `pids` cgroup + timeout kill | Contained (`state=dead_letter`, `exit_code=1`) |
| **2 MiB Stdout + `0x00` NUL Flood** | `BoundedLogSink` atomic byte cap + UTF-8 sanitizer | `output_truncated=true`, zero NUL bytes persisted, single `system` notice |
| **Network Exfiltration (`1.1.1.1:80`)** | `NetworkMode="none"`, `NetworkDisabled=true` | Socket blocked (`state=dead_letter`, `exit_code=1`) |
| **Subshell Timeout (`sleep 25` subshell)** | Docker `SIGKILL`; Local `-pgid` `SIGKILL` | Entire process group killed cleanly; 0 orphaned processes |
| **Cluster-Wide Run Cancellation (`POST /v1/runs/{id}/cancel`)** | Global `runs -> tasks` lock + `pg_notify('crucible_cancel')` | Cross-worker container cancel-to-kill+remove in **`61.32 ms`**; pending children cancelled; SSE emits `event: done` |
| **Cross-Worker Orphan Sweep** | `CleanupOrphans` strict `(crucible.managed=true, crucible.worker_id)` filter | Sweeping `worker-2` removes 100% of `worker-2` orphans while leaving `worker-1` live containers untouched |
| **Reaped Zombie Log & Artifact Fencing** | CTE `AppendLogChunk` + fenced `CompleteTaskSucceeded` + `WithOnLeaseLost` cancel | Stale `lease_epoch` writes return `ErrLeaseLost`; 0 stale logs or zombie `task_artifacts` persist; live container canceled promptly |
| **Artifact Security & Size Bounds** | `extraEnv` override after user `Env`, `task_edges` join, `64 KiB` / `96 KiB` caps | Spoofed `CRUCIBLE_INPUTS_JSON` ignored, unrelated sibling outputs isolated, malformed/duplicate/oversized artifacts rejected |
| **Opt-In Live Worker Crash (`ENABLE_CHAOS_API=true`)** | `POST /v1/chaos/workers/{id}/crash` -> `LISTEN crucible_chaos` (`403` when off) | `worker-2` crash swept (`reaped_leases_total` `0 -> 1`), surviving worker finished in `15.03 s` (`attempt=2, epoch=3`, `LEASE_FAILOVER_RECOVERED`), `0` leftovers |

### 5. Container Image Footprint

Built via multi-stage Alpine [Dockerfile](Dockerfile) (`CGO_ENABLED=0`):

| Image | Base | User | Measured Size (`docker images`) |
|---|---|---|---:|
| `crucible-api:latest` | `alpine:3.20` | `crucible` (non-root) | `19.1MB` |
| `crucible-worker-1:latest` | `alpine:3.20` | `root` (Docker socket access) | `19.9MB` |
| `crucible-worker-2:latest` | `alpine:3.20` | `root` (Docker socket access) | `19.9MB` |

For the chronological engineering and verification ledger across all phases, see [docs/PHASE_LOG.md](docs/PHASE_LOG.md).
