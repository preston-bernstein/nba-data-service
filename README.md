# NBA Data Service (Go)

[![Build](https://github.com/preston-bernstein/nba-data-service/actions/workflows/ci.yml/badge.svg)](https://github.com/preston-bernstein/nba-data-service/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/preston-bernstein/nba-data-service/branch/main/graph/badge.svg)](https://codecov.io/gh/preston-bernstein/nba-data-service)
[![Go Version](https://img.shields.io/badge/go-1.26-blue)](https://go.dev/doc/devel/release)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/github.com/preston-bernstein/nba-data-service)](https://goreportcard.com/report/github.com/preston-bernstein/nba-data-service)

### What it does
- Serves NBA games from JSON snapshot files on disk (`data/snapshots/games/YYYY-MM-DD.json`).
- With a balldontlie API key, it polls balldontlie and writes the snapshots. Without a key it never calls upstream and only serves the files already on disk ("snapshot-only mode").
- Games only. No team or player catalogs.
- In production it runs on the home Kubernetes cluster as `go-feed` (see [Where it runs](#where-it-runs)). Its one caller is the `api` service of `nba-analytics-hub`.

### Endpoints
- `GET /health`: liveness. `200 {"status":"ok"}`.
- `GET /ready`: readiness. `200` when the poller has data, `503` when it does not. Always `200` in snapshot-only mode.
- `GET /games?date=YYYY-MM-DD`: snapshot for one date. `date` is required and must be within 7 days of today (in `BALLDONTLIE_TIMEZONE`), or the answer is `400`.
- `GET /games/latest`: newest saved day that has games, with no date window. Only exists in snapshot-only mode; with a key it answers `404`.
- `GET /games/{id}`: one game by ID. It looks only in today's snapshot.
- `POST /admin/snapshots/refresh?date=YYYY-MM-DD&tz=TZ`: fetch and write one snapshot. Only mounted when `ADMIN_TOKEN` is set. Send `Authorization: Bearer <ADMIN_TOKEN>`. It needs a working provider, so it fails without a balldontlie key. It is not in `api/openapi.yaml`.
- Metrics: `GET /metrics` (Prometheus text) on `METRICS_PORT` (default `9090`), when `METRICS_ENABLED` is true (default).

The HTTP contract is `api/openapi.yaml`.

### Run locally
Create the snapshot folder first. Without it, snapshot writes fail with "no such file or directory".
```sh
mkdir -p data/snapshots
make run
# or
CGO_ENABLED=0 GOCACHE=$(pwd)/.cache/go-build go run ./cmd/server
```
The default provider is `fixture`: no network calls, fixed sample games. Fixture calls also go through the rate limiter, so the first snapshot takes a while. `/ready` answers `503` until the first poll finishes, and `/games` answers `502` until a snapshot exists.

### Test and gates
```sh
make test        # go test ./...
make coverage
bash scripts/gates.sh run --matching   # the same gates CI runs
```
Set up once per clone: `git config core.hooksPath .githooks`. The pre-commit hook runs the gates. `scripts/gates.sh` downloads the pinned gate bundle (`.gates-pin`) on first use.

CI (`.github/workflows/ci.yml`) has four jobs: tests with coverage, a build, `secret-scan` (gitleaks over the full history) and `image-scan` (builds the image, fails on a fixable CRITICAL or HIGH finding, and checks an SBOM). The gates run in `.github/workflows/gates.yml`. `deploy/*_test.go` checks the Dockerfile (numeric non-root `USER`), `trivy.yaml` and the CI jobs.

### Quick curl (fixture defaults, after the first poll)
```sh
curl http://localhost:4000/health
curl "http://localhost:4000/games?date=$(date +%F)"
curl http://localhost:4000/games/fixture-1
```

### Config (env)
Defaults come from `internal/config`.
- `PORT` (default `4000`)
- `PROVIDER` (`fixture` or `balldontlie`, default `fixture`)
- `POLL_INTERVAL` (default `2m`)
- `BALLDONTLIE_BASE_URL`, `BALLDONTLIE_API_KEY`, `BALLDONTLIE_TIMEZONE` (default `America/New_York`), `BALLDONTLIE_MAX_PAGES` (default `5`), `BALLDONTLIE_PAGE_DELAY` (default `0`). balldontlie answers `401` without a key. With `PROVIDER=balldontlie` and an empty key the service starts snapshot-only mode: it logs one warning, turns snapshot sync off, and reports ready.
- `LOG_LEVEL` (default `info`), `LOG_FORMAT` (`json` or `text`)
- Metrics: `METRICS_ENABLED` (default `true`), `METRICS_PORT` (default `9090`), `OTEL_SERVICE_NAME` (default `nba-data-service`), `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_INSECURE` (default `true`)
- Snapshots: `SNAPSHOT_SYNC_ENABLED` (default `true`), `SNAPSHOT_SYNC_DAYS` (default `7`), `SNAPSHOT_FUTURE_DAYS` (default `7`), `SNAPSHOT_SYNC_INTERVAL` (default `90s`), `SNAPSHOT_DAILY_HOUR` (UTC hour, default `2`)
- `ADMIN_TOKEN` enables the refresh endpoint.

### Limits and timeouts
- Requests: at most 64 in flight (more get `503` with `Retry-After: 1`) and a 1 KiB body cap. Server timeouts: 5 s for headers, 10 s to read and to write, 60 s idle.
- Upstream: each balldontlie call has a 10 s timeout and an 8 MiB body cap. Paging stops at `BALLDONTLIE_MAX_PAGES`. A rate-limit wrapper spaces provider calls.

### Postman
- Collection: `postman/nba-data-service.postman_collection.json`
- Vars: `baseUrl` (default `http://localhost:4000`), `date`, `id`, `tz`, `adminToken`

### Storage
- Snapshots: `data/snapshots/games/YYYY-MM-DD.json` plus `data/snapshots/manifest.json`. The path is relative to the working directory, so it is `/app/data/snapshots` in the image.
- Every read of `/games` comes from these files. There is no in-memory game cache.
- Files older than `SNAPSHOT_SYNC_DAYS` + 1 days are pruned.

### Data freshness
- With a key, the poller refreshes today and yesterday every `POLL_INTERVAL` and writes both snapshots.
- With a key and `SNAPSHOT_SYNC_ENABLED=true`, a snapshot sync runs in the background:
  - On startup, then daily at `SNAPSHOT_DAILY_HOUR` (UTC), it refetches every date in the window: the past days, today, and the future days. It waits `SNAPSHOT_SYNC_INTERVAL` (90s) between dates, so a full backfill takes about 20 minutes. Logs: `snapshot sync starting`, `snapshot sync initial backfill complete`.
  - A date's file is replaced only after its fetch succeeds. The new file is written to a temp file in the same directory, then renamed over the old one.
  - If a fetch fails (bad or expired key, upstream down, rate limit), the previous snapshot for that date stays and the service logs `snapshot sync fetch failed` with the date and error. `/games` keeps serving the old data.
  - Files outside the retention window are pruned after the refetch, never before it.
- Without a key, nothing refreshes. `/games` serves what is on disk and stops answering once the dates leave the 7-day window. `/games/latest` keeps serving the newest saved day.

### Where it runs
It ships as a container image. The `Dockerfile` sets `USER 1000:1000`. The service needs a read-only root filesystem and one writable volume at `/app/data`.
- Image: `<registry>/nba/go-feed@sha256:...`. Build it from the `Dockerfile` in this repo and pin the digest in your deployment.
- Ports: `4000` (HTTP) and `9090` (metrics). Run one replica with a `Recreate` strategy and a 256Mi memory limit.
- Env: `PROVIDER=balldontlie`, `BALLDONTLIE_BASE_URL`, `BALLDONTLIE_TIMEZONE`, `PORT`, `METRICS_PORT`. Supply `BALLDONTLIE_API_KEY` from a secret store. Without it the service runs snapshot-only.
- Caller: the `api` service (`nba-analytics-hub`) reaches it at `http://go-feed:4000` (`GAMES_SERVICE_URL`). Allow only `api` into port 4000. Egress is HTTPS to public addresses only.
- Probes: liveness `/health`, readiness `/ready`.

The deployment manifests and runbooks are kept outside this repo.

### Structure
- `cmd/server`: entrypoint.
- `internal/http`: router, handlers, middleware.
- `internal/providers`: fixture, balldontlie, retry/limit wrappers.
- `internal/snapshots`: file store, writer, syncer.
- `internal/config`, `logging`, `metrics`, `poller`, `server`.
- `deploy`: tests for the Dockerfile and `trivy.yaml`.

### Notes
- Module: `github.com/preston-bernstein/nba-data-service`. Go 1.26.
- Use `LOG_FORMAT=text` and `LOG_LEVEL=debug` for local readability.
- `trivy.yaml` skips `vendor/` so the scan covers only this repo's Dockerfile.
- Commit style: `docs/COMMIT_CONVENTIONS.md`.
