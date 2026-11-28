# Crucible — Phase Log

## Live System Snapshot
- **Current Phase:** Phase 1 Complete (Foundation, Schema, DAG Validator, Fenced Store)
- **Go / DB Stack:** Go 1.23+ (`go1.26.8`), PostgreSQL 16 (`postgres:16-alpine`, port `5433`), `pgx/v5`, `golangci-lint v2.15.0`
- **Implemented Packages:** `internal/domain` (types, sentinel errors, Kahn DAG & bounds validator), `internal/store` (advisory-locked embedded migrations, `CreateRun`/`GetRun`/`ListRuns`, `SKIP LOCKED` dispatch & `lease_epoch` fencing, diamond-DAG promotion, `WITH RECURSIVE` dead-letter cascade, lease reaper, dead-letter replay, cursor logs)
- **Verification Status:** `golangci-lint run ./...` (0 issues); `go test -v -race -count=1 ./...` (all domain unit tests & 7 PostgreSQL race-tested integration tests PASS)

---

### Phase 1 — Repository Scaffolding, Schema, DAG Validator & Fenced Store (2026-11-28)
- Added `.gitignore`, `go.mod`, `.golangci.yml` (v2 schema), `Makefile`, and `docker-compose.yml` (`postgres:16-alpine` on host `5433`).
- Created `001_init.sql` (`runs`, `tasks`, `task_edges`, `task_logs`, `workers`, partial dispatch/lease indexes) and advisory-locked embedded `Migrate`.
- Implemented `internal/domain` types, sentinel errors, and `ValidateCreateRunRequest` (bounds checks, duplicate keys, unknown deps, Kahn cycle detection).
- Implemented `internal/store` fenced dispatch (`ClaimNextTask`, `RenewLease`, `CompleteTaskSucceeded`, `CompleteTaskFailed`), `ReapExpiredLeases`, `ReplayDeadLetterTask`, and cursor-paginated logs with deterministic `ORDER BY id ASC FOR UPDATE` locking and parent `runs FOR UPDATE` completion evaluation.
- Verified: `golangci-lint run ./...` -> 0 issues; `DATABASE_URL="postgres://crucible:crucible@127.0.0.1:5433/crucible?sslmode=disable" go test -v -race -count=1 ./...` -> PASS (`crucible/internal/domain`, `crucible/tests/integration`).
