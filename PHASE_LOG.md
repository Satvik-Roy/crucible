# Crucible — Phase Log

## Live System Snapshot
- **Current Phase:** Phase 2 Complete (Worker Pool, LISTEN/NOTIFY, Hardened Docker & Local Runtimes, Bounded Logs)
- **Go / DB / Runtime Stack:** Go 1.23+ (`go1.26.8`), PostgreSQL 16 (`postgres:16-alpine`, port `5433`), Docker Engine `29.1.3` (`github.com/docker/docker v28.5.2+incompatible`), `pgx/v5`, `golangci-lint v2.15.0`
- **Implemented Packages:** `internal/config`, `internal/domain`, `internal/store` (+ `002_task_runtime.sql`, `workers.go`, runtime-filtered `ClaimNextTask`, `pg_notify('crucible_tasks', '')`), `internal/sandbox` (`BoundedLogSink`, `DockerRuntime`, `LocalRuntime`), `internal/worker` (`Pool`), `cmd/worker`
- **Verification Status:** `golangci-lint run ./...` (0 issues); `go test -v -race -count=1 ./...` (6 domain unit tests, 3 bounded-log unit tests, 7 store tests, 7 Docker/local/worker integration tests PASS); `go build ./cmd/worker` PASS; 0 orphan `crucible.managed=true` containers

---

### Phase 1 — Repository Scaffolding, Schema, DAG Validator & Fenced Store (2026-11-28)
- Added `.gitignore`, `go.mod`, `.golangci.yml` (v2 schema), `Makefile`, and `docker-compose.yml` (`postgres:16-alpine` on host `5433`).
- Created `001_init.sql` (`runs`, `tasks`, `task_edges`, `task_logs`, `workers`, partial dispatch/lease indexes) and advisory-locked embedded `Migrate`.
- Implemented `internal/domain` types, sentinel errors, and `ValidateCreateRunRequest` (bounds checks, duplicate keys, unknown deps, Kahn cycle detection).
- Implemented `internal/store` fenced dispatch (`ClaimNextTask`, `RenewLease`, `CompleteTaskSucceeded`, `CompleteTaskFailed`), `ReapExpiredLeases`, `ReplayDeadLetterTask`, and cursor-paginated logs with deterministic `ORDER BY id ASC FOR UPDATE` locking and parent `runs FOR UPDATE` completion evaluation.
- Verified: `golangci-lint run ./...` -> 0 issues; `DATABASE_URL="postgres://crucible:crucible@127.0.0.1:5433/crucible?sslmode=disable" go test -v -race -count=1 ./...` -> PASS (`crucible/internal/domain`, `crucible/tests/integration`).

### Phase 2 — Config, LISTEN/NOTIFY Worker Pool, Hardened Docker & Local Runtimes (2026-11-28)
- Added `internal/config` (`WorkerConfig` env parsing + `HEARTBEAT_INTERVAL_MS < LEASE_TTL_MS/2` validation) and `002_task_runtime.sql` adding `tasks.runtime` + updated `idx_tasks_ready_dispatch`.
- Added `internal/store/workers.go` (`UpsertWorkerHeartbeat`, `ListActiveWorkers`, `DeleteWorker`), `MarkTaskOutputTruncated`, runtime-filtered `ClaimNextTask`, and `pg_notify('crucible_tasks', '')` on ready transitions (`CreateRun`, `CompleteTaskSucceeded`, `CompleteTaskFailed`, `ReapExpiredLeases`, `ReplayDeadLetterTask` resetting `output_truncated = FALSE`).
- Implemented `internal/sandbox`: `BoundedLogSink` (atomic cap, NUL/UTF-8 sanitization, single system truncation notice, non-blocking drain), `DockerRuntime` (attach-before-start, `MemorySwap=Memory`, `ReadonlyRootfs`, `CapDrop=ALL`, `NetworkMode=none`, `crucible.*` labels, `CleanupOrphans`), and `LocalRuntime` (`Setpgid` + `-pgid` `SIGKILL`).
- Implemented `internal/worker.Pool` (standalone `pgx.Connect` `LISTEN crucible_tasks`, fenced per-task heartbeat canceling `execCtx` on `ErrLeaseLost`, fresh 5s flush/completion ctx, graceful drain) and `cmd/worker`.
- Verified: `golangci-lint run ./...` -> 0 issues; `DATABASE_URL="postgres://crucible:crucible@127.0.0.1:5433/crucible?sslmode=disable" go test -v -race -count=1 ./...` -> PASS (`domain`, `sandbox`, 14 integration tests incl. OOM/fork/flood/network/timeout/Python diamond DAG/local pgid kill); `go build ./cmd/worker` PASS; 0 orphan containers.
