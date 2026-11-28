# Crucible — Phase Log

## Live System Snapshot
- **Current Phase:** Phase 3 Complete (HTTP/SSE Control Plane, Background Reaper, Embedded Web UI, Multi-Stage Docker Compose Stack)
- **Go / DB / Runtime Stack:** Go 1.23+ (`go1.26.8`), PostgreSQL 16 (`postgres:16-alpine`, port `5433`), Docker Engine `29.1.3` (`github.com/docker/docker v28.5.2+incompatible`), `pgx/v5`, `golangci-lint v2.15.0`
- **Implemented Packages:** `internal/config` (`WorkerConfig`, `APIConfig`), `internal/domain`, `internal/store`, `internal/sandbox`, `internal/worker`, `internal/api` (`Server`, `ReaperLoop`, REST + SSE log streaming), `web` (embedded zero-build UI), `cmd/api`, `cmd/worker`
- **Container Stack:** `crucible-api:latest` (`19MB`, non-root `crucible` user on `:8080`), `crucible-worker:latest` (`19.8MB`, 2 Docker-mode workers `worker-1`/`worker-2`), `postgres:16-alpine`
- **Verification Status:** `golangci-lint run ./...` (0 issues); `go test -v -race -count=1 ./...` (6 domain tests, 3 sandbox tests, 18 integration tests incl. API/SSE/ReaperLoop PASS); `docker compose up -d --build --wait` + live Python eval diamond DAG & adversarial smoke suite PASS; 0 orphan `crucible.managed=true` containers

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

### Phase 3 — HTTP/SSE Control Plane, Reaper Loop, Embedded Web Console & Compose Stack (2026-11-28)
- Added `APIConfig` (`internal/config`), `RunTaskSummary`/`SystemMetrics` (`internal/domain`), and `CreateRunWithStatus`, `GetTask`, `ListRunsFiltered`, `GetSystemMetrics` (`internal/store`).
- Implemented `internal/api` (`Server` with Go 1.22+ `http.ServeMux`, 1 MiB body limit, `Unwrap()` logging wrapper, `WriteTimeout=0`, SSE `/v1/tasks/{id}/logs/stream` honoring `Last-Event-ID`/`after_id` with final drain + `event: done`, and `ReaperLoop`) + `cmd/api`.
- Built zero-build embedded UI (`web/embed.go`, `index.html`, `styles.css`, `app.js`) with live metrics/worker chips, 1-click presets, topological SVG DAG renderer, DLQ replay, and SSE log terminal, plus `examples/` JSON payloads.
- Added multi-stage `Dockerfile` (`crucible-api:latest` `19MB`, `crucible-worker:latest` `19.8MB`), updated `docker-compose.yml` (`postgres`, `api`, `worker-1`, `worker-2`) and `Makefile`, and added `tests/integration/api_sse_test.go`.
- Verified: `golangci-lint run ./...` -> 0 issues; `go test -v -race -count=1 ./...` -> all unit + 18 integration tests PASS; `docker compose up -d --build --wait` live smoke suite (`/healthz` 200, 2 workers, eval diamond `succeeded`, adversarial OOM 137 / fork contained / flood `output_truncated=true` / network blocked, 0 orphan `crucible.managed=true` containers).
