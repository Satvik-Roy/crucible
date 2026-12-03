# Crucible — Phase Log

## Live System Snapshot
- **Current Phase:** Phase 5 Complete — Epoch-Fenced Log Writes, Content-Addressed DAG Artifact Handoff & Artifact Provenance Console
- **Go / DB / Runtime Stack:** Go 1.23+ (`go1.26.8`), PostgreSQL 16 (`postgres:16-alpine`, port `5433`), Docker Engine `29.1.3` (`github.com/docker/docker v28.5.2+incompatible`), `pgx/v5`, `golangci-lint v2.15.0`, Node `v22.18.0` + Playwright `1.59.1`
- **Implemented Packages:** `internal/config`, `internal/domain` (incl. canonical JSON/SHA-256 artifacts), `internal/store` (`003_task_artifacts.sql`, CTE fenced `AppendLogChunk`, transactional `task_artifacts`), `internal/sandbox` (`ArtifactExtractor`, `WithOnLeaseLost`, `extraEnv` override), `internal/worker`, `internal/api` (`GET /v1/tasks/{id}/artifact`), `web` (Artifact Provenance inspector), `cmd/api`, `cmd/worker`, `benchmarks/{bench_scheduler,bench_sandbox,bench_chaos}`, `tests/e2e/smoke.js`
- **Container Stack:** `crucible-api:latest` (`19MB`, non-root `crucible` user on `:8080`), `crucible-worker:latest` (`19.8MB`, 2 Docker-mode workers `worker-1`/`worker-2`), `postgres:16-alpine`
- **Verification Status:** `golangci-lint run ./...` (0 issues); `go test -v -race -count=1 ./...` (6 domain + 8 sandbox + 25 integration tests PASS in `18.964s`); `make build` PASS; `docker compose up -d --build --wait` + `npm run test:e2e` PASS (0 page/console errors); 0 orphan `crucible.managed=true` containers

---

### Phase 1 — Repository Scaffolding, Schema, DAG Validator & Fenced Store (2026-11-28)
- Added `.gitignore`, `go.mod`, `.golangci.yml` (v2 schema), `Makefile`, and `docker-compose.yml` (`postgres:16-alpine` on host `5433`).
- Created `001_init.sql` (`runs`, `tasks`, `task_edges`, `task_logs`, `workers`, partial dispatch/lease indexes) and advisory-locked embedded `Migrate`.
- Implemented `internal/domain` types, sentinel errors, and `ValidateCreateRunRequest` (bounds checks, duplicate keys, unknown deps, Kahn cycle detection).
- Implemented `internal/store` fenced dispatch (`ClaimNextTask`, `RenewLease`, `CompleteTaskSucceeded`, `CompleteTaskFailed`), `ReapExpiredLeases`, `ReplayDeadLetterTask`, and cursor-paginated logs with deterministic `ORDER BY id ASC FOR UPDATE` locking and parent `runs FOR UPDATE` completion evaluation.
- Verified: `golangci-lint run ./...` -> 0 issues; `DATABASE_URL="postgres://crucible:crucible@127.0.0.1:5433/crucible?sslmode=disable\" go test -v -race -count=1 ./...` -> PASS (`crucible/internal/domain`, `crucible/tests/integration`).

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

### Phase 4 — Hardening Audit, Benchmarks, Playwright E2E & README (2026-11-28)
- Audited `internal/sandbox/docker.go`: enforced strict `(crucible.managed=true, crucible.worker_id)` filter on `CleanupOrphans` (defaulting empty ID to `r.workerID`) and detached 10s `context.Background()` timeouts on kill/remove; added `TestDockerCleanupOrphans_WorkerIsolationNoFratricide`.
- Added `benchmarks/bench_scheduler`, `benchmarks/bench_sandbox`, and `benchmarks/bench_chaos`, plus `package.json`, `tests/e2e/smoke.js`, and `README.md` with Mermaid architecture/state diagrams and Staff-level tradeoff analysis.
- Measured benchmarks (`i5-1235U`, 12 CPUs): Scheduler peak `847.60 tasks/s` (`c=16`, `24.69 ms` dispatch p50 at `c=32`, 0 dupes/deadlocks); Sandbox `17.58/s` `alpine:3.20` (`c=8`, `194.81 ms` p50 at `c=1`) & `13.48/s` `python:3.12-alpine` (`c=8`); Chaos `SIGKILL` reaped in `1691.89 ms`, `3/3` runs (`12/12` tasks) recovered in `11.70 s`, `0` leftovers.
- Verified: `golangci-lint run ./...` -> 0 issues; `go test -race -count=1 ./...` -> PASS; `docker compose up -d --build --wait` + `npm run test:e2e` -> PASS (0 console/page errors, 0 leftover containers).

### Phase 5 — Epoch-Fenced Log Writes, Content-Addressed Artifact Handoff & Provenance UI (2026-12-03)
- Enforced single-statement CTE `lease_epoch` fencing in `store.AppendLogChunk` returning `domain.ErrLeaseLost`, wired `WithOnLeaseLost` on `BoundedLogSink` to immediately cancel zombie `execCtx`, and locked parent `runs FOR UPDATE` before `task_artifacts` FK inserts / child locks in `CompleteTaskSucceeded`, `CompleteTaskFailed`, `ReapExpiredLeases`, and `ReplayDeadLetterTask` (eliminating `SQLSTATE 40P01` upgrade deadlocks).
- Added `003_task_artifacts.sql` (`task_artifacts`), `domain.CanonicalizeArtifact` (`<= 64 KiB` sorted JSON + SHA-256), `O(64 KiB)` streaming `sandbox.ArtifactExtractor` (`__CRUCIBLE_ARTIFACT__=`), direct-parent `task_edges` artifact injection via tamper-resistant `CRUCIBLE_INPUTS_JSON` (`<= 96 KiB`) + `CRUCIBLE_INPUT_PROVENANCE_JSON`, and `GET /v1/tasks/{id}/artifact` + `Run.Artifacts`.
- Upgraded `examples/eval_diamond_dag.json` & `web/app.js` preset to real `merge_intervals` model evaluation (`model_beta` wins `1.00` vs `model_alpha` `0.50`), added `sha:` node badges + Artifact Provenance UI panel, and documented guarantees/threat boundaries in `README.md`.
- Verified: `golangci-lint run ./...` (0 issues); `go test -v -race -count=1 ./...` (6 domain + 8 sandbox + 25 integration tests PASS in `18.964s`); `make build` PASS; `docker compose up -d --build --wait` + `npm run test:e2e` PASS (0 page/console errors); 0 leftover `crucible.managed=true` containers.
