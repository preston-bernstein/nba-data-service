---
reviewed: 2026-12-13
---
# Threat model: nba-data-service

A small Go HTTP service. It serves NBA game snapshots from JSON files. With a balldontlie API key it also polls balldontlie and writes those files. It runs as one replica in a private Kubernetes cluster. Its only caller is the `api` service of nba-analytics-hub. The cluster manifests live in a private repo, so cluster controls are named in words here.

## Assets
- The balldontlie API key. It is read from the environment in `internal/config/balldontlie.go` and sent as a Bearer header by `internal/providers/balldontlie/client.go`.
- The admin token (`ADMIN_TOKEN`). It guards the refresh route in `internal/http/handlers/admin.go`.
- Snapshot integrity. The files under `data/snapshots/` (written by `internal/snapshots/writer.go`) are the only source of every `/games` answer.
- Service availability. The hub depends on this service for game data.
- The container image and the release path. A bad image or workflow runs with the key and the volume.
- Repo integrity. The repo is public, so a leaked private hostname or address is an asset loss (`internal/opsec/no_private_literals_test.go`).

## Entry points / trust boundaries
- E1 `GET /health`, `GET /ready`: HTTP on port 4000. Any pod that can reach the port. Trusts nothing in the request. Boundary: caller network to service.
- E2 `GET /games?date=`, `GET /games/latest`, `GET /games/{id}`: HTTP on port 4000. Intended caller is the hub `api` pod. Trusts only the query string and path, which it validates. Boundary: caller to snapshot files.
- E3 `POST /admin/snapshots/refresh`: HTTP on port 4000. Mounted only when `ADMIN_TOKEN` is set. The caller must send the Bearer token. Trusts the `date` and `tz` query values after validation. Boundary: caller to snapshot writer and upstream API.
- E4 `GET /metrics`: Prometheus text on port 9090, when metrics are on (default). No authentication. Trusts nothing in the request.
- E5 Request headers on every route: `X-Request-ID` and `X-Forwarded-For`. Both are caller-controlled and end up in logs and response headers (`internal/http/middleware/middleware.go`).
- E6 balldontlie API responses: the poller and the snapshot sync fetch JSON over HTTPS. Upstream data is untrusted. Boundary: internet to snapshot files.
- E7 Snapshot files on the data volume: read on every `/games` call. Trusted as written by this service. Boundary: volume to HTTP response.
- E8 Environment variables and secrets at start: `BALLDONTLIE_BASE_URL`, `BALLDONTLIE_API_KEY`, `ADMIN_TOKEN`, `PROVIDER`. Set by the deployer, trusted.
- E9 CI and build: pull requests, the workflows in `.github/workflows/`, Go modules, the base images in `Dockerfile`, and the gate bundle fetched by `scripts/gates.sh`.

## Threats
- T1 (E3, spoofing) A caller guesses or steals the admin token and forces refreshes or overwrites snapshots.
- T2 (E3, tampering) A caller with the token writes attacker-chosen dates or time zones into snapshot files or paths.
- T3 (E3, elevation of privilege) The admin route is reachable by any pod that can reach port 4000, not only by an operator.
- T4 (E2, information disclosure) A crafted date or ID reads files outside the snapshot folder.
- T5 (E1, denial of service) A flood of requests, slow clients or oversized requests exhausts the single replica.
- T6 (E4, information disclosure) The unauthenticated metrics port exposes internals to any pod that can reach it.
- T7 (E5, repudiation) A caller forges `X-Forwarded-For` or `X-Request-ID` and pollutes or misattributes audit logs.
- T8 (E6, tampering) A hostile or compromised upstream response, or a wrong `BALLDONTLIE_BASE_URL`, injects bad game data or an unbounded body into the snapshots.
- T9 (E6, information disclosure) The API key is sent to the wrong host, or an upstream error echoes it into logs.
- T10 (E7, tampering) Someone with write access to the volume edits a snapshot, or a crash leaves a half-written file.
- T11 (E8, information disclosure) Secrets leak through the repo, logs or the image.
- T12 (E9, tampering) A malicious dependency, base image, GitHub Action or gate bundle runs code in CI or in the shipped image.
- T13 (E9, elevation of privilege) The container runs as root or with extra privileges, so a bug in the service gives the attacker the node.
- T14 (E9, information disclosure) A change commits private hostnames, addresses or registry names into this public repo.
- T15 (E6, denial of service) A slow or looping upstream stalls the poller, or paging runs without bound.

## Mitigations
- T1 mitigated: the route answers 401 unless the Bearer token matches, and it does not exist when `ADMIN_TOKEN` is empty, in `internal/http/handlers/admin.go` and tested in `internal/http/handlers/admin_test.go`. Residual: see T3.
- T2 mitigated: `date` must parse as `YYYY-MM-DD` and `tz` must load as an IANA zone before any write, in `internal/http/handlers/admin.go`, tested in `internal/http/handlers/admin_test.go`.
- T3 mitigated: the token is compared with `subtle.ConstantTimeCompare` in `internal/http/handlers/admin.go`, tested in `internal/http/handlers/admin_test.go`. A per-caller rate limit is not added: a pod-level network policy limits port 4000 to the hub `api` pod, and `ADMIN_TOKEN` stays unset in production unless a refresh is needed. Low.
- T4 mitigated: dates go through `time.Parse` with a fixed layout, which rejects any `/` or `..`, and `/games` also limits dates to a 7-day window, in `internal/gamedate/gamedate.go` and `internal/http/handlers/handlers.go`, tested in `internal/http/handlers/handlers_test.go`.
- T5 mitigated: `ReadHeaderTimeout`, a 1 KiB request body cap and a 64-request in-flight cap (503 with `Retry-After` when full) in `internal/server/server.go`, `internal/server/timeouts.go` and `internal/http/middleware/limits.go`, tested in `internal/http/middleware/limits_test.go` and `internal/server/http_server_test.go`.
- T6 open: the metrics server in `internal/metrics/metrics.go` has no authentication. The cluster network policy admits no pod to port 9090, so only same-node probes or a future scrape rule can reach it. Low. Fix: bind it to loopback or add a scrape-only policy when a scraper is added.
- T7 open: `ClientIP` in `internal/http/requestmeta/requestmeta.go` trusts the first `X-Forwarded-For` value from any caller. `X-Request-ID` is safe because `SanitizeRequestID` limits it to 64 safe characters, tested in `internal/http/requestmeta/requestmeta_test.go`. Low. Fix: use `X-Forwarded-For` only from a known proxy, or log `RemoteAddr` next to it.
- T8 mitigated: each upstream page is read through `io.LimitReader` (8 MiB) in `internal/providers/balldontlie/client.go`, tested in `internal/providers/balldontlie/client_test.go`. Each game is also checked against fixed bounds (positive id, scores 0-500, period 0-20, season range, bounded team codes and text, no control characters, RFC 3339 time, no team playing itself) before it is mapped, and one bad game fails the whole page so nothing is written, in `internal/providers/balldontlie/validate.go`, tested in `internal/providers/balldontlie/validate_test.go`. Request input is already checked: `date` and `tz` in `internal/http/handlers/admin.go` and `date` and the game id in `internal/http/handlers/handlers.go`. The call goes to a fixed default URL over HTTPS, and cluster egress allows only public HTTPS. Low.
- T9 mitigated: the key is sent only to the configured `BALLDONTLIE_BASE_URL` (a deployer-set value), error bodies are cut to 512 bytes, and the project rule is never to log secrets, in `internal/providers/balldontlie/client.go` and `AGENTS.md`. No test proves the key never reaches a log, so treat this as partial.
- T10 mitigated: each snapshot is written to a temp file and renamed over the old one, and a failed fetch keeps the old file, in `internal/snapshots/fileio.go` and `internal/snapshots/sync.go`, tested in `internal/snapshots/backfill_keeps_snapshots_test.go`. Write access to the volume itself is a deployer control and is an accepted dependency.
- T11 mitigated: the key and token come from the environment only, and `.env.example` holds placeholders. The `secret-scan` job in `.github/workflows/ci.yml` runs a SHA-256 pinned gitleaks over the full git history on every push and pull request, tested in `deploy/ci_security_test.go`.
- T12 mitigated: actions are pinned to full SHAs with `persist-credentials: false` in `.github/workflows/ci.yml`, base images are pinned by digest in `Dockerfile`, and Dependabot has a 7-day cooldown in `.github/dependabot.yml`. The `image-scan` job in `.github/workflows/ci.yml` builds the image, fails on a fixable CRITICAL or HIGH finding with a pinned trivy, and builds a CycloneDX SBOM (the gha pack forbids artifact upload, so it is checked and counted in the job log, not stored), tested in `deploy/ci_security_test.go`. Residual: the gate bundle is fetched by SHA from another repo (`.gates-pin`, checked against a hash list by `scripts/gates.sh`), and images are not signed. Medium-low.
- T13 mitigated: the image runs as numeric `USER 1000:1000` and the test fails if that changes, in `Dockerfile` and `deploy/dockerfile_test.go`. The cluster also drops all capabilities and uses a read-only root; that is set in the private cluster repo.
- T14 mitigated: a test fails on any private address, internal domain or registry name in a tracked file, in `internal/opsec/no_private_literals_test.go`.
- T15 mitigated: the upstream client has a 10-second timeout, paging stops at `BALLDONTLIE_MAX_PAGES`, and a rate-limit wrapper sits in front of the provider, in `internal/providers/balldontlie/constants.go` and `internal/providers/limit_provider.go`, tested in `internal/providers/limit_provider_test.go`.
