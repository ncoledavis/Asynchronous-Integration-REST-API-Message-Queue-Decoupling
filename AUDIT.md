# Messaging Architecture Audit

| Check | Anti-pattern to look for | Implementation | Where |
|---|---|---|---|
| Real broker | in-memory array / background task as "queue" | RabbitMQ container; API and worker are separate processes sharing no memory | `docker-compose.yml`, `src/broker.js` |
| Immediate 202 | API awaits worker | API awaits only the broker's publisher confirm, never the worker | `src/api.js` |
| ACK/NACK | `noAck: true` / ack before work | `noAck:false`; `ack` only after status=completed; poison and exhausted messages `nack(requeue=false)` | `src/worker.js` |
| Durability | transient queues/messages | durable exchange + queue, `persistent:true`, broker and Redis volumes, Redis AOF | `src/broker.js`, compose |
| Idempotency | duplicate side effects on redelivery | completed jobs are acked and skipped; side effect guarded by Redis `SET NX` | `src/worker.js`, `src/store.js` |
| DLQ | poison pill blocks/loops queue | queue has `x-dead-letter-exchange`; malformed JSON/validation failures and jobs failing `MAX_ATTEMPTS` go to `orders.fulfillment.dlq` | `src/broker.js` |
| Backpressure | unbounded concurrency | `prefetch` (default 1) | `src/worker.js` |
| Publish reliability | fire-and-forget publish | confirm channel; 503 if not confirmed | `src/broker.js`, `src/api.js` |

## Issues typically found in an AI first draft and how they were handled
Fill in against your own first-draft output (see PROMPT_LOG.md). Common findings:
- `autoAck`/`noAck: true`, or ack at message receipt, which loses jobs on crash. Fixed: ack after success.
- Status stored in a JS `Map` inside the API process, so the worker cannot update it. Fixed: Redis.
- No retry cap, so a failing message requeues forever (hot loop). Fixed: attempt header + DLQ after 3.
- `JSON.parse` errors thrown inside the consumer, killing the worker. Fixed: caught and dead-lettered.

## Known limitations
- Retry waits inside the worker (holds the prefetch slot) instead of a delay queue/TTL exchange.
- Status write then publish is not atomic; a publish failure leaves a `queued` record that never runs (API returns 503).
- Ack is at-least-once; the idempotency check has a small race if two workers process the same job simultaneously.
