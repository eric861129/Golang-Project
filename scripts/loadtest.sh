#!/usr/bin/env bash
# Runs the relay against the database in HOOKRELAY_DATABASE_URL, puts it under
# load and checks that it stops cleanly. Prints Markdown.
set -euo pipefail

export HOOKRELAY_ENCRYPTION_KEY="$(openssl rand -base64 32)"
export HOOKRELAY_API_KEYS="$(openssl rand -hex 24)"
export HOOKDEMO_API_KEY="$HOOKRELAY_API_KEYS"
export HOOKRELAY_ALLOW_INSECURE_TARGETS=true # the receiver runs on localhost
export HOOKRELAY_RETRY_BASE_DELAY=200ms HOOKRELAY_BREAKER_COOLDOWN=1s HOOKRELAY_LOG_LEVEL=error

go build -o bin/ ./cmd/...
bin/hookrelay & relay=$!
trap 'kill "$relay" 2>/dev/null || true' EXIT
timeout 20 sh -c 'until bin/hookrelay healthcheck 2>/dev/null; do sleep 0.2; done'

deferred() { curl -s 127.0.0.1:9090/metrics | awk '/^hookrelay_deliveries_deferred_total/ {n += $2} END {print n + 0}'; }
scenario() {
  local title=$1 before
  shift
  before=$(deferred)
  printf '### %s\n\n```\n' "$title"
  bin/hookdemo load "$@"
  printf 'claims without attempt %d\n```\n\n' $(($(deferred) - before))
}
scenario "Light load, one event at a time" -events 1000 -endpoints 1 -publishers 1
scenario "Four healthy endpoints" -events 5000 -endpoints 4
scenario "One healthy endpoint with a backlog" -events 10000 -endpoints 1
scenario "Receiver fails 10% of the requests" -events 2000 -endpoints 4 -fail-rate 0.1

trap - EXIT
kill -TERM "$relay"
wait "$relay" # fails unless the relay exits cleanly
echo "Graceful stop: exit code 0"
