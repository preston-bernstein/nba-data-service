#!/usr/bin/env bash
# Render the NBA data env files on the NAS from the vault (homelab mount, path nas/nba-data). Run from the Mac:
#   scripts/render-nas-env.sh            render both files
#   scripts/render-nas-env.sh --dry-run  show what would be rendered
#   scripts/render-nas-env.sh <ssh-host> use another host for the NAS (default nas-agent)
# Unchanged files are left alone. Values are never printed. This does not restart anything.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=/dev/null
source "${HOME_INFRA_DIR:-$HOME/dev/home-infra}/tools/deploy-lib/deploy-lib.sh"
# deploy-lib sets DL_SSH_HOST=desktop-agent when sourced, so pick the NAS after it.
export DL_SSH_HOST="nas-agent"
dl_main "$@"

dl_render_env deploy/ingest.env.map /volume1/docker/nba-data/ingest/.env agent:users 0600
dl_render_env deploy/postgres.env.map /volume1/docker/nba-data/postgres.env root:root 0600
