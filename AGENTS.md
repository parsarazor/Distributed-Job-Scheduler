# AGENTS.md

Multi-tenant distributed background job scheduler in Go (`github.com/parsarazor/distributed-job-scheduler`), backed by PostgreSQL (source of truth + transactional outbox + leases/fencing) and RabbitMQ (per-job-name execution queues).

## Commands

CI sets `GOFLAGS=-mod=readonly` and `GOTOOLCHAIN=local` with Go `1.26.12` (`.github/workflows/ci.yml`, `go.mod` `toolchain go1.26.12`; `go.mod` declares `go 1.26.11` and `Dockerfile` still builds with `golang:1.26.11-alpine3.23`).

### Fast, Docker-free checks (CI job: `checks`)

```bash
# Formatting (must produce no output)
unformatted="$(find . -type f -name '*.go' -not -path './vendor/*' -print0 | xargs -0 gofmt -l)"
test -z "$unformatted" || { printf 'Run gofmt on:\n%s\n' "$unformatted"; exit 1; }

make build            # go build ./...
make vet              # go vet ./...
make test             # env -u DATABASE_URL -u INTEGRATION go test -race ./... -count=1 -cover
make lint             # go run honnef.co/go/tools/cmd/staticcheck@v0.8.1 ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.2.0 ./...
```

### Protobuf & Buf validation (CI job: `checks`)

CI pins `protoc` `v35.1` and `buf` `v1.65.0`. `make proto` hard-checks `protoc --version` equals `libprotoc 35.1`.

```bash
buf build
buf lint
make proto-tools      # installs protoc-gen-go@v1.36.12 and protoc-gen-go-grpc@v1.5.1
make proto            # regenerates pkg/api/v1/*.pb.go from proto/v1/*.proto
git diff --exit-code -- pkg/api/v1
test -z "$(git ls-files --others --exclude-standard -- pkg/api/v1)"
```

### Live integration tests (Docker required; CI job: `integration`)

```bash
docker info
make test-integration # env -u DATABASE_URL -u TEST_POSTGRES_DSN -u TEST_RABBITMQ_URL INTEGRATION=1 go test -race ./internal/postgres ./internal/integration -count=1 -timeout=15m
```

- Live tests skip unless `INTEGRATION=1` is set (`internal/testinfra.RequireIntegration`). An inherited `DATABASE_URL` never enables live writes.
- Without Docker, set both `TEST_POSTGRES_DSN` and `TEST_RABBITMQ_URL` to **dedicated disposable** servers (Postgres tests create/drop databases; RabbitMQ tests declare and delete canonical queues). `TEST_RABBITMQ_RESTART` optionally names an absolute executable to restart that disposable broker.

### Deployment smoke test (Docker Compose required; CI job: `deployment`)

```bash
bash .github/scripts/deployment-smoke.sh
```

Requires `docker compose`, `curl`, and `jq`. It validates `docker compose config --quiet`, builds and boots `scheduler` and `worker` under a unique `COMPOSE_PROJECT_NAME`, checks `/readyz` on `127.0.0.1:9090` and `127.0.0.1:9091`, asserts container UID `65532`, verifies RabbitMQ message persistence across container recreate via `:15672/api` (`RABBITMQ_HOSTNAME=ci-rabbit-legacy`), upgrades `legacy_v1` and `legacy_v2` databases to schema `22:false` via the `migrate` service, and runs `docker compose down --volumes` on exit.

### Local run & migration targets

```bash
make demo             # go run ./cmd/demo (in-process, no Docker)
make run-scheduler    # go run ./cmd/scheduler (needs STORAGE/env vars)
make run-worker       # go run ./cmd/worker (needs SCHEDULER_ADDR, RABBITMQ_URL, WORKER_TOKEN)
make migrate          # runs migrate -path ./migrations -database "$dsn" up (requires DATABASE_URL)
```

`make migrate` automatically appends `options=-c%20lock_timeout%3D5s` to `DATABASE_URL` when `options=` is not already present (required for `CONCURRENTLY` index migrations).

Compose files:
- `docker-compose.yml` — Postgres 16, RabbitMQ 4.3, `migrate` (`migrate/migrate:v4.19.1`), `scheduler`, `worker`. Host ports bind to `127.0.0.1` (`50051`, `50052`, `9090`, `9091`, `15672`).
- `docker-compose.ha.yml` — two scheduler replicas aliased as `scheduler-pool` (`docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build`).
- `benchmark.compose.yml` — exposes Postgres on `127.0.0.1:55432` and tunes `REAPER_INTERVAL=1s`, `MAX_CONCURRENCY=100`, `LEASE_TTL=5s`.

## Code layout

| Path | Purpose |
|---|---|
| `cmd/scheduler/` | gRPC `SchedulerService` (`:50051`), background loops (`dispatch`, `outbox`, `retry recovery`, `lease reaper`, `retention`), operations HTTP (`:9090`). |
| `cmd/worker/` | Runs `pkg/worker` plus the admin-only `WorkerService` port (`:50052`) and operations HTTP (`:9091`). Registers `send-email`, `benchmark-noop`, and `benchmark-hold` when `APP_ENV` is `development` or `demo`. |
| `cmd/schedctl/` | Admin CLI for tenants (`create`, `list`, `update`, `rotate-key`) and worker credentials (`create`, `list`, `revoke`). |
| `cmd/benchmark/` | Load/chaos benchmark harness (`throughput`, `latency`, `chaos`, `broker`, `db`); writes outputs under `benchmark-results/<run-id>/`. |
| `cmd/demo/` | Zero-dependency in-process lifecycle demo using memory stores and broker. |
| `pkg/worker/` | Public handler SDK. Must stay free of database/storage packages. |
| `pkg/api/v1/` | **Generated** protobuf and gRPC Go code (`*.pb.go`, `*_grpc.pb.go`). Do not hand-edit. |
| `proto/v1/` | `job.proto`, `scheduler.proto`, `worker.proto` (`buf.yaml`, `buf.gen.yaml`). |
| `examples/sendemail/` | Sample `send-email` handler used by `cmd/worker` in development. |
| `internal/domain/` | Core entities, `legalTransitions` state machine (`job.go`), `ExponentialBackoffWithJitter` (`backoff.go`), sentinel errors (`errors.go`). |
| `internal/repository/` | Interfaces for repositories, `Transactor`, and `Operations`. |
| `internal/service/` | Scheduler/worker business logic, gRPC servers (`SchedulerServer`, `WorkerServer`), auth interceptors, tenant/worker-credential admin, priority/status mappers (`mapper.go`), negative cache. |
| `internal/postgres/` | `pgx/v5` repositories, transactor, lease/dispatch/submission/operations SQL, schema check (`SchemaVersion = 22`). |
| `internal/memory/` | Process-private in-memory repositories/transactor implementing `internal/repository`. |
| `internal/broker/` | Broker interface, RabbitMQ (`amqp091-go`) and in-memory implementations, per-job-name queue routing (`routing.go`), validation. |
| `internal/app/` | Env wiring (`NewFromEnv`), TLS/auth/storage validation (`config.go`), gRPC server & `RuntimeHealth` (`server.go`, `health.go`), operations HTTP (`/metrics`, `/readyz`, `/healthz`). |
| `internal/telemetry/` | Prometheus metrics, JSON `slog` setup, optional OTLP gRPC trace export. |
| `internal/workersdk/` | Bridge letting `cmd/worker` access `*service.Worker` behind `*pkg/worker.Worker`. |
| `internal/testinfra/` | Disposable Postgres/RabbitMQ testcontainers helpers (`RequireIntegration`, `StartPostgres`, `StartRabbitMQ`). |
| `internal/integration/` | End-to-end live Postgres + RabbitMQ tests (gated by `INTEGRATION=1`). |
| `migrations/` | Versioned SQL pairs `000001`–`000022` (`*.up.sql` / `*.down.sql`). |
| `.github/` | `workflows/ci.yml` (`Go CI`) and `scripts/deployment-smoke.sh`. |
| `docs/` | `adr/ADR.md`, `migration-notes-schema-v18.md`, and HTML reports. |
| `Dockerfile` | Builds static (`CGO_ENABLED=0`) `/bin/scheduler`, `/bin/worker`, `/bin/schedctl` on `alpine:3.23.8`, running as `65532:65532`. |

## Conventions

- **Go toolchain & deps:** Use Go toolchain `1.26.12` (`go.mod` `toolchain` and CI; module directive remains `go 1.26.11`) with `GOFLAGS=-mod=readonly`. Keep `go.mod`/`go.sum` unchanged unless intentionally updating dependencies.
- **Commit style:** Recent PRs predominantly use Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`) with lowercase concise subjects; a few commits (e.g. benchmark harness) use plain capitalized imperatives. Prefer `type: short summary`.
- **Errors & gRPC mapping:** Define sentinel errors in `internal/domain/errors.go`, wrap with `%w`, and match via `errors.Is`. Map domain errors to gRPC status codes centrally in `toGRPCError` (`internal/service/scheduler_grpc.go`) without leaking internal details.
- **Priority mapping:** Never cast `int32(req.Priority)` to `domain.JobPriority`. Use `ProtoToDomainPriority` / `DomainToProtoPriority` in `internal/service/mapper.go` (proto ordinals 1–4 map to DB weights `0`, `2`, `5`, `10`).
- **State transitions & DB clock:** Route job status changes through `internal/domain`'s `legalTransitions` map. In `internal/postgres/`, use `clock_timestamp()` rather than `NOW()` for lease/expiry checks so long transactions cannot observe stale timestamps.
- **Logging & telemetry:** Use `log/slog` (configured as JSON to `os.Stderr` in `internal/telemetry.Init`). Keep Prometheus metric labels low-cardinality (no tenant or job IDs).
- **Testing:** Write tests with the standard library `testing` package (`t.Fatal`/`t.Fatalf`/`t.Errorf`, `errors.Is`, table-driven `t.Run`). `stretchr/testify` is only an indirect dependency in `go.mod`, not used in repo tests. Prefer `internal/memory` for fast unit tests and mirror contracts in `internal/postgres` / `internal/integration`.
- **Worker SDK boundary:** `TestDependencyBoundary` in `pkg/worker/worker_test.go` runs `go list -deps .` and forbids `/internal/postgres`, `/internal/memory`, `/internal/app`, and `github.com/jackc/pgx` inside `pkg/worker`.
- **Generated files:** Never edit `pkg/api/v1/*.pb.go` manually; edit `proto/v1/*.proto` and regenerate with `make proto-tools && make proto`. Keep `buf.yaml` / `buf.gen.yaml` clean (`buf lint` uses `MINIMAL` except `PACKAGE_DIRECTORY_MATCH`).

## Gotchas & prerequisites

- **CI check names:** Workflow `Go CI` defines exactly three jobs: `checks`, `integration`, and `deployment`.
- **Local tool availability:** `buf`, `migrate`, and the pinned `protoc` `35.1` may not be installed locally (e.g., Homebrew installs newer `protoc` versions, which `make proto` rejects). Only `checks` verifies proto regeneration; `deployment` runs `migrate` via Docker Compose.
- **Database migrations:**
  - `postgres.SchemaVersion` (`internal/postgres/postgres.go`) must match the latest migration (`000022`); startup and `/readyz` reject missing or dirty `schema_migrations`.
  - Migrations `000007` (`up`), `000009`, and `000011`–`000018` use `CONCURRENTLY` and cannot run inside an explicit transaction block.
  - Do not run `migrate force` on arbitrary dirty or partial databases; `deployment-smoke.sh` covers verified v1/v2 baselines only.
- **Worker & storage trust boundary:**
  - `pkg/worker.ConfigFromEnv` (and `cmd/worker`) refuses to start if `DATABASE_URL` is set; workers need `SCHEDULER_ADDR`, `RABBITMQ_URL`, and `WORKER_TOKEN`.
  - `STORAGE=memory` and `DEMO_SEED=true` require `APP_ENV=development`. Default/production mode enforces verified TCP TLS (`sslmode=verify-full`) for Postgres, `amqps://` for RabbitMQ, TLS certs for gRPC, and 32+ visible ASCII tokens distinct from the demo token.
  - `ADMIN_TOKEN` must differ from `WORKER_TOKEN` and is omitted/disabled by default in `docker-compose.yml`. `NO_WORKER_TIMEOUT` cannot exceed `144h` (outbox retention of 7 days minus 1 day).
- **Queue routing:** Per-job queues use `jobs.execute.<name>`; names over 242 bytes, containing non-visible ASCII, equal to `quarantine`, or starting with `h.` hash to `jobs.execute.h.<32-hex-sha256-prefix>` (`internal/broker/routing.go`). Unused job-name queues expire after 1 hour.
- **RabbitMQ volumes:** Node identity depends on `RABBITMQ_NODENAME=rabbit@${RABBITMQ_HOSTNAME:-rabbitmq}`; keep `RABBITMQ_HOSTNAME` unchanged when reusing a volume.
- **Container image versions:** `docker-compose.yml` pins Postgres `16.16-alpine3.23` and RabbitMQ `4.3.8-management-alpine`, whereas `internal/testinfra/containers.go` pins Postgres `17-alpine` and RabbitMQ `4.1-alpine`.
- **README note:** `README.md` mentions `cmd/shopflow/`, which does not exist in this repository.
- **Secrets & ignores:** `.gitignore` ignores `.env`, `.env.*` (except `.env.example`), `*.pem`, `*.key`, and `/benchmark-results/`. Never commit credentials.
