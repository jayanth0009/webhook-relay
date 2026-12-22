#!/usr/bin/env bash
# Runs the whole thing end to end: a healthy target, a signed webhook, a
# duplicate, a forged signature, then a target that fails until the event is
# dead. Leaves both processes running so the dashboard can be opened; Ctrl-C
# stops them.
set -euo pipefail
cd "$(dirname "$0")/.."

SECRET=${SECRET:-demo-secret}
RELAY=${RELAY:-http://127.0.0.1:8480}
TARGET=${TARGET:-http://127.0.0.1:9180/hooks}

go build -o bin/webhookd ./cmd/webhookd
go build -o bin/echo-target ./cmd/echo-target
rm -rf demo-data

./bin/echo-target -addr :9180 > /tmp/echo-target.log 2>&1 &
TARGET_PID=$!
./bin/webhookd -addr :8480 -target "$TARGET" -secret "$SECRET" \
  -max-attempts 3 -interval 200ms -dir ./demo-data > /tmp/webhookd.log 2>&1 &
RELAY_PID=$!
cleanup() { kill "$RELAY_PID" "$TARGET_PID" 2>/dev/null || true; }
trap cleanup EXIT INT TERM

for _ in $(seq 1 50); do
  if curl -fsS "$RELAY/healthz" > /dev/null 2>&1; then break; fi
  sleep 0.1
done

send() { # send <event-id> <source> <body> [secret]
  local id=$1 source=$2 body=$3 secret=${4:-$SECRET} ts sig
  ts=$(date +%s)
  sig=$(printf '%s.%s' "$ts" "$body" | openssl dgst -sha256 -hmac "$secret" -r | cut -d' ' -f1)
  printf '%-22s -> ' "$id"
  curl -sS -o /dev/null -w '%{http_code}\n' -X POST "$RELAY/hooks/$source" \
    -H "X-Event-ID: $id" -H "X-Timestamp: $ts" -H "X-Signature: sha256=$sig" \
    -H 'Content-Type: application/json' -d "$body"
}

echo "signed webhooks, healthy target:"
send evt_1001 stripe '{"type":"invoice.paid","amount":4200}'
send evt_1002 github '{"action":"opened","number":42}'
sleep 1

echo "the same event again, then a forged signature:"
send evt_1001 stripe '{"type":"invoice.paid","amount":4200}'
send evt_1003 stripe '{"type":"invoice.paid","amount":4200}' wrong-secret

echo "now the target starts failing:"
kill "$TARGET_PID" 2>/dev/null || true
sleep 0.2
send evt_1004 shopify '{"topic":"orders/create","id":991}'
sleep 6

echo
curl -sS "$RELAY/status" | python3 -m json.tool | head -30
echo
echo "dashboard: $RELAY  (logs: /tmp/webhookd.log, /tmp/echo-target.log)"
echo "Ctrl-C to stop both processes."
wait "$RELAY_PID"
