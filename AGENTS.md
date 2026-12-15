<!-- last-reviewed: 2026-12-13 -->
# Agent guide: nba-data-service

A small Go HTTP service. It serves NBA games from JSON snapshot files. With a balldontlie API key it also polls balldontlie and writes the snapshots. `README.md` has the endpoints and env vars.

## Commands

- Test: `make test` (`go test ./...`, CGO off). Coverage: `make coverage`.
- Build: `make build` (writes `bin/server`). Run: `mkdir -p data/snapshots && make run`.
- Format: `make fmt`. Module tidy: `make tidy`.
- The gates (the pack table is in `deploy/pack_gates_test.go`; update it when a pack starts to apply): `bash scripts/gates.sh run core gha go docker writing shell layout repo-governance supply-chain logging`. CI runs the same gates. The first run downloads the bundle pinned in `.gates-pin`.
- Set up once per clone: `npm ci --prefix .github/gate-tools` (commitlint for the git-workflow gate), then `git config core.hooksPath .githooks`. The hook runs the gates. Never commit with `--no-verify`.

## Layout

- `cmd/server`: entrypoint.
- `internal/http`: router, handlers, middleware.
- `internal/providers`: fixture and balldontlie providers, retry and rate-limit wrappers.
- `internal/snapshots`: file store, writer, syncer. `internal/poller`: refresh loop.
- `internal/config`, `logging`, `metrics`, `server`: wiring.
- `internal/testkit`, `internal/teststubs`: shared test helpers.
- `api/openapi.yaml`: the HTTP contract. `deploy/*_test.go`: tests for the Dockerfile and `trivy.yaml`.
- `docs/COMMIT_CONVENTIONS.md`: commit style.

## Packs that apply

core, go, docker, gha, writing, logging, layout, repo-governance, supply-chain, shell, core-logic and git-workflow. Pack rules live in the shared gate bundle, not in this file. Run the gates to see them.

## Rules

- Reuse before you write. Search `internal/` for an existing helper first.
- A behavior change ships with a Go test that fails without it.
- Wrap errors with context. Never swallow one. Do not add a blanket `//nolint`; give the linter name and a reason.
- Log with `slog` as JSON. Never log secrets, tokens or response bodies.
- Pin every Docker image by version and digest. The image runs as numeric non-root `USER 1000:1000`.
- Pin every GitHub Action to a full SHA, with `persist-credentials: false` on checkout.
- Waivers (`.layout-allow`, `.supply-chain-allow`) each need a reason and may only shrink. Never edit a limit to make a run pass. Fix the code.

## Traps

- Snapshot writes fail unless `data/snapshots/` exists. `data/` is git-ignored.
- The default provider is `fixture`. It makes no network calls. Without a balldontlie key the service runs snapshot-only: `/games/latest` works and nothing refreshes.
- `GET /games` only accepts dates within 7 days of today.
- `POST /admin/snapshots/refresh` is not in `api/openapi.yaml`. It is only mounted when `ADMIN_TOKEN` is set.
- `trivy.yaml` and `.hadolint.yaml` must stay at the repo root. The tools read them from the working directory.
- `CLAUDE*` and `docs-internal/` are git-ignored on purpose. Do not commit them.
- Never put hostnames, IPs, vault paths or keys in this repo. It is public.
