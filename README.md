# webhook-relay

**Problem:** a webhook endpoint that drops an event because the system behind it was restarting is worse than no endpoint at all, because the sender believes it was delivered. This accepts signed webhooks, writes them down before answering, and keeps retrying until they land or land in a dead-letter queue you can see and re-drive.

![Relay dashboard](docs/dashboard.png)

That is the real dashboard from `scripts/demo.sh`: two webhooks delivered, one duplicate refused, one forged signature rejected, and one event dead after three tries against a target that was down.

## What it does

- **Verifies the sender.** HMAC-SHA256 over `<timestamp>.<body>`, plus a freshness window so a captured request cannot be replayed an hour later.
- **Deduplicates.** The event ID is the key. A redelivered webhook answers `200 duplicate` and is not queued twice, which is what makes the sender's own retries safe.
- **Writes before answering.** The event is appended and fsynced, then the response goes out. Nothing is acknowledged that is not on disk.
- **Retries with backoff.** One second, doubling, capped at a minute. After `-max-attempts` failures the event is dead and stops consuming attempts.
- **Shows its state.** A dashboard with counts, every event's tries and last error, and a Retry button that re-queues a dead event. Plus `/status` and `/events` as JSON.

## Quickstart

```bash
go build -o bin/webhookd ./cmd/webhookd
go build -o bin/echo-target ./cmd/echo-target

./bin/echo-target -addr :9180 &                    # stand-in for the receiving system
./bin/webhookd -addr :8480 -target http://127.0.0.1:9180/hooks \
  -secret demo-secret -max-attempts 3 -interval 200ms -dir ./demo-data
```

Then open <http://127.0.0.1:8480/> for the dashboard. `scripts/demo.sh` does all of the above and sends the four webhooks in the screenshot, so the whole thing can be seen in about fifteen seconds.

Sending one by hand:

```bash
TS=$(date +%s); BODY='{"type":"invoice.paid","amount":4200}'
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac demo-secret -r | cut -d' ' -f1)
curl -i -X POST http://127.0.0.1:8480/hooks/stripe \
  -H "X-Event-ID: evt_1" -H "X-Timestamp: $TS" -H "X-Signature: sha256=$SIG" \
  -H 'Content-Type: application/json' -d "$BODY"
```

## What the demo prints

```
signed webhooks, healthy target:
evt_1001               -> 202
evt_1002               -> 202
the same event again, then a forged signature:
evt_1001               -> 200
evt_1003               -> 401
now the target starts failing:
evt_1004               -> 202
```

The relay log for the last one:

```
accepted event=evt_1004 source=shopify bytes=34
event=evt_1004 source=shopify state=retrying attempts=1
event=evt_1004 source=shopify state=retrying attempts=2
event=evt_1004 source=shopify state=dead attempts=3
```

Three tries, one second apart and then two, then it stops and waits for a human.

## Design decisions

- **Three append-only files instead of a database.** `events.jsonl`, `attempts.jsonl`, `retries.jsonl`. Current state is folded from the attempts on read. A crash mid-write loses at most the last line, history is never rewritten, and `cat` is a valid debugging tool.
- **Attempts and failures are different numbers.** A delivered event usually shows two tries and one failure; a dead one shows three and three. Collapsing them hides the retry that worked.
- **A manual retry is an event, not an edit.** It appends to `retries.jsonl`, and every attempt at or before it stops counting. No row is ever updated in place.
- **The signature covers the timestamp.** Signing the body alone would let anyone replay a captured request forever.
- **Reject early, store late.** Signature, then event ID, then the write. A rejected request never touches the queue.

## Tests

```bash
go test ./...     # 26 tests, standard library only
```

| package | what is covered |
| --- | --- |
| `internal/sign` | signature stability, tampered body, stale timestamp, missing headers |
| `internal/store` | duplicate IDs, retry scheduling, dead after max attempts, delivered state, manual retry, state surviving a restart, backoff doubling and cap |
| `internal/deliver` | body and headers reach the target unchanged, 500 keeps the event for retry, an unreachable target is recorded, the run loop delivers what is due |
| `internal/server` | accepted and stored, 401 on a bad signature, 401 on a replay, duplicate is not queued twice, missing event ID is a 400, status JSON, dashboard shows a dead letter and its Retry button, retry re-queues, health check |

## Limits

- One target for every source, and one shared secret. Real deployments need a target and a secret per source; the store already keeps the source, so that is a config change rather than a redesign.
- The dashboard has no authentication. It is meant for localhost or a private network, and it should not be exposed as it is.
- No rate limiting, no per-source concurrency cap, and no ordering guarantee beyond arrival order.
- Backoff is capped at a minute and there is no jitter, so a fleet of these would retry in step. Jitter belongs in `RetryDelay` when that matters.
- Bodies over 1 MiB are truncated by the reader, and the store keeps the body as a string, so binary payloads should be base64 by the sender.
- Single process. Two relays pointed at the same directory would fight over the append-only files.

## Layout

```
cmd/webhookd        the relay: flags, wiring, graceful shutdown
cmd/echo-target     a stand-in receiver, with a -fail mode
internal/sign       HMAC signing and verification
internal/store      append-only event and attempt logs, state derivation
internal/deliver    the delivery loop and the attempt recorder
internal/server     HTTP handlers and the dashboard template
scripts/demo.sh     the whole demo in one script
docs/dashboard.png  the screenshot above
```
