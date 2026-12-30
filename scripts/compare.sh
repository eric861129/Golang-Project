#!/usr/bin/env bash
# Measures several revisions on one machine and alternates between them.
# Numbers from separate CI runs cannot be compared: the machines differ.
# usage: compare.sh REV...   needs HOOKRELAY_DATABASE_URL and psql
set -euo pipefail

export HOOKRELAY_ENCRYPTION_KEY="$(openssl rand -base64 32)"
export HOOKRELAY_API_KEYS="$(openssl rand -hex 24)"
export HOOKDEMO_API_KEY="$HOOKRELAY_API_KEYS"
export HOOKRELAY_ALLOW_INSECURE_TARGETS=true HOOKRELAY_LOG_LEVEL=error
server="$HOOKRELAY_DATABASE_URL"

go build -o bin/ ./cmd/hookdemo
for rev in "$@"; do
  [[ $rev =~ ^[0-9a-f]{7,40}$ ]] || { echo "not a commit hash: $rev" >&2; exit 2; }
  git worktree add --quiet --detach ".compare/$rev" "$rev"
  (cd ".compare/$rev" && go build -o "$OLDPWD/bin/hookrelay-$rev" ./cmd/hookrelay)
  psql "$server" -qc "CREATE DATABASE compare_$rev"
done

wasted() { curl -s 127.0.0.1:9090/metrics | awk '/^hookrelay_deliveries_deferred_total/ {n += $2} END {print n + 0}'; }
measure() {
  local round=$1 rev=$2 endpoints=$3 events=$4 before result
  before=$(wasted)
  result=$(bin/hookdemo load -endpoints "$endpoints" -events "$events")
  echo "| $round | $rev | $endpoints | $(sed -nE 's/^deliveries received.*\((.*)\/s\)$/\1/p' <<<"$result") | $(($(wasted) - before)) |"
}

echo '| Round | Revision | Endpoints | Deliveries/s | Claims without attempt |'
echo '| ---: | --- | ---: | ---: | ---: |'
for round in 1 2 3; do
  for rev in "$@"; do
    HOOKRELAY_DATABASE_URL="${server%/*}/compare_$rev" "bin/hookrelay-$rev" & relay=$!
    timeout 20 sh -c "until bin/hookrelay-$rev healthcheck 2>/dev/null; do sleep 0.2; done"
    measure "$round" "$rev" 1 5000
    measure "$round" "$rev" 4 2500
    kill -TERM "$relay"
    wait "$relay"
  done
done
