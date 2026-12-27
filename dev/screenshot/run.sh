#!/usr/bin/env bash
# Retakes docs/images/grafana-dashboard.png and grafana-dashboard-top.png from
# an empty dev stack. It takes a little over 15 minutes, which is the time
# range the pictures show.
#
#   dev/screenshot/run.sh                 write to docs/images
#   OUT=/tmp/shots dev/screenshot/run.sh  write somewhere else
#   MINUTES=3 dev/screenshot/run.sh       a quick try with little data
#   KEEP=1 dev/screenshot/run.sh          leave the stack running afterwards
#
# It needs docker and uv, and the ports of the dev stack must be free, so stop
# `docker compose up` first.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose=(docker compose -p dagster-screenshot -f "$root/docker-compose.yaml" -f "$root/dev/screenshot/compose.yaml")

cleanup() {
  [ -n "${KEEP:-}" ] || "${compose[@]}" down -v
}

# Before the stack is up: the first download takes long, and the graphs would
# show that idle time.
uv run --no-project --with playwright playwright install chromium

# Only this project's volumes: the dev stack's are under another name.
"${compose[@]}" down -v
trap cleanup EXIT
"${compose[@]}" up -d --build

uv run --no-project --with playwright --with pillow python "$root/dev/screenshot/shoot.py" \
  --minutes "${MINUTES:-15}" --out "${OUT:-$root/docs/images}"
