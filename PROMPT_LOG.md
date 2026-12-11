# AI Prompt Log

How to use this file: paste the prompt below into the AI tool of your choice, save the output in a separate folder (for example `draft/`), audit it, and record what you actually observed. Only write down results that really happened.

## Prompt 1 (initial draft), ready to paste

```
Act as a senior distributed systems architect. Build a decoupled, event-driven
order-processing service using Node.js 18+ with Express and RabbitMQ (amqplib).
Orders are placed through a synchronous REST API and fulfilled in the background.

Requirements:

1. Ingress REST API (producer)
   - POST /api/jobs with body { customer: string, items: [{ sku: string, qty: positive integer }] }.
     Validate input and return 400 with error details on failure.
   - Generate a UUID job ID, store status "queued", publish the job to RabbitMQ,
     and IMMEDIATELY return HTTP 202 Accepted with { jobId, status: "queued" }.
     Do not wait for the worker.
   - GET /api/jobs/:id returns the job status (queued, processing, completed, failed),
     or 404 if unknown.

2. Message broker
   - Docker Compose file for RabbitMQ (with management UI) and Redis.
   - Use a real external broker. Do not use an in-memory array, EventEmitter,
     setTimeout, or an in-process background task as the queue.

3. Worker (consumer), a separate process from the API
   - Consume continuously from the queue and simulate 3-5 seconds of work.
   - Persist status changes in a shared store (Redis) so the API can read what the worker writes.
   - Use explicit manual acknowledgments: ACK only after successful processing,
     NACK on failure. Do not use auto-ack.
   - Retry transient failures up to 3 times, then send the message to a dead-letter queue.
     Malformed (poison) messages must go straight to the dead-letter queue without retry.
   - The consumer must be idempotent: a redelivered message for an already-completed job
     must not repeat the business side effect.
   - Set a prefetch limit so concurrency is controlled.

4. Durability
   - Declare the exchange and queues as durable and publish messages as persistent.
   - Use publisher confirms so the API only returns 202 after the broker has accepted the message.

5. Lightweight frontend
   - A single HTML page served by the API with a form to submit orders and a table that
     polls GET /api/jobs/:id every second, showing queued -> processing -> completed.
   - A "Burst x5" button that submits 5 orders at once.

Deliverables: package.json, docker-compose.yml, API code, worker code, the HTML page,
and step-by-step setup commands. Add short comments explaining each ACK/NACK decision.
```

## Audit of the draft (fill in from your real output)

Check each item and note the file and line where you found it:

| Check | What you saw | Fixed? |
|---|---|---|
| Real broker, not an in-memory queue | | |
| API returns 202 without awaiting the worker | | |
| Manual ack, ACK only after success (no `noAck: true`) | | |
| Durable queue + persistent messages | | |
| Status store shared between API and worker (not a Map inside the API) | | |
| Retry cap and dead-letter queue | | |
| Malformed JSON handled without crashing the worker | | |
| Idempotent handling of redelivery | | |
| Publisher confirms | | |

## Prompt 2 (fixes), if needed

Record the exact follow-up prompt you used to fix defects, or note that you patched them by hand.

## Verification

Record what you ran (`npm run qa`, crash test, DLQ test) and the real results.
