#!/usr/bin/env bash
# End-to-end demo of runtime UDP port switching, against Docker Compose.
#
#   ./scripts/demo-ports.sh            # old + new port in parallel, then retire old
#   ./scripts/demo-ports.sh --conflict # above, plus a busy-port rollback demo
#
# Requires: docker compose v2, curl. Assumes slave HTTP API on localhost:8001
# and the demo ports 5353/5354 mapped in docker-compose.yml.
set -euo pipefail

SLAVE=${SLAVE:-http://localhost:8001}
CONFLICT=0
[[ "${1:-}" == "--conflict" ]] && CONFLICT=1

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
probe() {  # probe <port>
  docker compose exec -T slave python -m dnslab.probe --port "$1" lab.test SOA || true
}
put_ports() {  # put_ports '<json>'
  curl -sS -w '  [http %{http_code}]\n' -X POST "$SLAVE/ports" \
    -H 'Content-Type: application/json' -d "$1"
}

if [[ $CONFLICT -eq 1 ]]; then
  say "starting port-blocker (holds udp/5399 inside the slave container)"
  docker compose --profile conflict up -d --build
else
  say "starting master + slave"
  docker compose up -d --build
fi

say "waiting for the slave API"
for _ in $(seq 1 60); do
  curl -sf "$SLAVE/ports" >/dev/null && break
  sleep 1
done
curl -sS "$SLAVE/ports"; echo

say "seed a record on the master and sync it"
curl -sS -X POST http://localhost:8000/records/bulk \
  -H 'Content-Type: application/json' \
  -d '{"records":[{"name":"host1.lab.test","ip":"10.0.0.1"}]}' >/dev/null
curl -sS -X POST "$SLAVE/sync" -H 'Content-Type: application/json' -d '{}'; echo

say "step 1: old port 5353 only"
probe 5353

say "step 2: open the new port 5354, keep 5353 (both answer)"
put_ports '{"ports":[5353,5354]}'
probe 5353
probe 5354

say "step 3: retire the old port 5353 (only 5354 answers)"
put_ports '{"ports":[5354]}'
probe 5353
probe 5354

say "step 4: reopen 5353 for the next demo run"
put_ports '{"ports":[5353,5354]}'

if [[ $CONFLICT -eq 1 ]]; then
  say "step 5: try to add a busy port 5399 (expect 409, list unchanged, 5353/5354 keep answering)"
  put_ports '{"ports":[5353,5354,5399]}'
  curl -sS "$SLAVE/ports"; echo
  probe 5353
  probe 5354
fi

say "step 6: restart the slave; the last committed list is reloaded"
docker compose restart slave >/dev/null
for _ in $(seq 1 60); do
  curl -sf "$SLAVE/ports" >/dev/null && break
  sleep 1
done
curl -sS "$SLAVE/ports"; echo
probe 5353
probe 5354

say "done. Swagger UI: http://localhost:8001/docs  (端口管理: GET/POST /ports)"
