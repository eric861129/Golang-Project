#!/usr/bin/env bash
# Checks the "Try it" section of the README.
set -euo pipefail
trap 'docker compose down --volumes' EXIT

docker compose up --build --wait --wait-timeout 90
AUTH='Authorization: Bearer local-development-key'
curl -sS --fail localhost:8080/v1/endpoints -H "$AUTH" -d '{"url":"http://receiver:8090"}'
curl -sS --fail localhost:8080/v1/events -H "$AUTH" -H 'Idempotency-Key: order-42' \
  -d '{"type":"invoice.paid","payload":{"invoice":42}}'

for _ in $(seq 20); do
  if curl -sS --fail localhost:8080/v1/deliveries -H "$AUTH" | grep '"status":"succeeded"'; then
    docker compose logs receiver | grep invoice
    exit 0
  fi
  sleep 0.5
done
docker compose logs
exit 1
