# Crucible — Engineering & Agent Guardrails

## Stack & Hard Constraints
- **Language:** Go 1.23+ (stdlib `net/http` with Go 1.22+ ServeMux routing; zero web frameworks).
- **Database:** PostgreSQL 16 via `github.com/jackc/pgx/v5` + `pgxpool`. Raw parameterized SQL only — NO ORMs (no GORM/Ent/Bun). Migrations live in `internal/store/migrations/` embedded via `//go:embed`.
- **Container Runtime:** Sibling containers via host `/var/run/docker.sock` (never nested privileged DinD) + `local` (`setpgid`) benchmark runtime.

## Mandatory Concurrency & Safety Invariants
1. **Fencing Tokens:** Every task claim, expired-lease reap, and dead-letter replay MUST increment `lease_epoch`. Heartbeats and terminal state transitions MUST match `(id, state='running', worker_id, lease_epoch)` and return `domain.ErrLeaseLost` when `RowsAffected() == 0`.
2. **Non-Blocking Dispatch & Reaping:** Both worker claiming and expired-lease reaping MUST use `FOR UPDATE SKIP LOCKED`.
3. **Deadlock-Free Global Lock Hierarchy (`runs -> tasks -> task_artifacts`):** Every multi-row state-transition transaction (`CompleteTaskSucceeded`, `CompleteTaskFailed`, `ReapExpiredLeases`, `ReplayDeadLetterTask`, `CancelRun`) MUST acquire row locks strictly in global hierarchy order: `runs` (`ORDER BY id ASC FOR UPDATE`, or `FOR UPDATE SKIP LOCKED` in `ReapExpiredLeases`) -> `tasks` (`ORDER BY id ASC FOR UPDATE` across target, pending child, or `WITH RECURSIVE` descendant rows) -> `task_artifacts`. When given only a `task_id`, fetch `run_id` via an unlocked read first, then lock `runs` before locking/updating any `tasks` rows or checking remaining non-terminal tasks.
4. **No Unbounded Memory/Logs:** All sandbox `stdout`/`stderr` capture MUST flow through a bounded writer (default cap `256 KiB` per attempt). Exceeding the cap sets `output_truncated = true` and drains remaining bytes to `io.Discard` without blocking the child process.
5. **Hard Sandbox Profile (Docker Runtime):** Every container MUST set `Memory`, `NanoCPUs`, `PidsLimit`, `NetworkMode: "none"` (when `network_disabled=true`), `ReadonlyRootfs: true` with bounded `/tmp` tmpfs, `CapDrop: ["ALL"]`, `SecurityOpt: ["no-new-privileges"]`, and labels `crucible.managed=true`, `crucible.worker_id`, `crucible.task_id`, `crucible.lease_epoch`.
6. **Context & Lifecycle Hygiene:** Every goroutine must respect `context.Context` cancellation and be tracked by a `sync.WaitGroup` for graceful `SIGINT`/`SIGTERM` draining. Never swallow errors (`errcheck`); wrap with `%w` context.
7. **Code & Dependency Hygiene:** Delete obsolete or refactored code cleanly instead of leaving commented-out zombie blocks (Git tracks history). Do not add unapproved external dependencies.

## Mandatory Verification Gates (Before Reporting Any Phase Done)
1. `golangci-lint run ./...` exits with 0 issues.
2. `go test -race -count=1 ./...` passes completely (including PostgreSQL integration tests when DB is up).
3. Update `docs/PHASE_LOG.md` (update the top Live System Snapshot in-place + append a concise `<= 12`-line phase entry with commit/verification status) after verification passes.
