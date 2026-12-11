# Async Order Pipeline: REST Ingestion + RabbitMQ Decoupling

An order-placement service where a synchronous REST API accepts requests and a RabbitMQ queue hands the slow work to a separate background worker. The API returns `202 Accepted` immediately. Clients poll for status.

Stack: Node.js/Express, RabbitMQ 3.13, Redis 7 (status store), Docker Compose.

## 1. Architecture Topology & Data Flow

```
                         (1) POST /api/jobs                      (3) publish (persistent,
 +----------+  -------------------------------->  +-----------+      publisher confirm)    +-----------------------+
 |  Client  |                                      | REST API  |  ------------------------> |       RabbitMQ        |
 | browser/ |  <-------------------------------   | (Producer)|                            |  exchange: orders.x   |
 |  curl    |   (4) 202 Accepted + jobId           +-----------+                            |  queue: orders.       |
 +----------+                                         |    ^                                |         fulfillment   |
      |                                               |    |                                |  (durable)            |
      | (8) GET /api/jobs/:id  (poll)                 |    | (7) read status                +-----------------------+
      +---------------------------------------------->+    |                                  |              |
                                                      |    |                      (5) deliver |              | NACK requeue=false
                                          (2) status= |    |                    (prefetch=1)  v              | (poison / 3 failed
                                              queued  v    |                          +-------------+        |  attempts)
                                                 +----------------+   (6) processing,  |   Worker    |        v
                                                 |  Status Store  | <----------------- |  (Consumer) |   +------------------+
                                                 |    (Redis)     |    completed       +-------------+   | Dead-Letter Queue|
                                                 +----------------+    then ACK -----> RabbitMQ          | orders.          |
                                                                                                         | fulfillment.dlq  |
                                                                                                         +------------------+
```

```mermaid
flowchart LR
  C[Client] -- "POST /api/jobs" --> A[REST API Producer]
  A -- "202 + jobId" --> C
  A -- "status=queued" --> S[(Redis Status Store)]
  A -- "persistent publish + confirm" --> Q[[RabbitMQ orders.fulfillment]]
  Q -- "deliver, prefetch=1" --> W[Worker Consumer]
  W -- "processing / completed" --> S
  W -- "ACK after success" --> Q
  W -. "NACK requeue=false" .-> D[[Dead-Letter Queue]]
  C -- "GET /api/jobs/:id" --> A
  A -- "read" --> S
```

**Flow**
1. The client sends `POST /api/jobs`. The API validates the body (400 on failure).
2. The API writes `status=queued` for a new UUID job ID to Redis.
3. The API publishes a persistent message to a durable queue and waits only for the broker's publisher confirm (503 if not confirmed).
4. The API returns `202` with the job ID. It never waits for the worker.
5. The worker receives the message (manual ack, `prefetch=1`).
6. The worker sets `processing`, simulates 3-5 s of work, sets `completed`, then ACKs.
7. A transient failure is retried by republishing with an attempt counter. After 3 attempts, or for a malformed message, the worker NACKs with `requeue=false` and RabbitMQ routes it to the dead-letter queue.
8. The client polls `GET /api/jobs/:id`, which reads Redis.

**Key files:** `src/api.js` (producer), `src/worker.js` (consumer), `src/broker.js` (topology), `src/store.js` (Redis), `src/validate.js`, `public/index.html` (dashboard), `scripts/qa.js` (automated checks).

## 2. Prerequisites & Run Guide

**Prerequisites:** Node.js 18+, Docker with Compose, ports 3000, 5672, 15672 and 6379 free.

```bash
# 0. Install dependencies
npm install

# 1. Start the broker and status store
docker compose up -d
#    RabbitMQ management UI: http://localhost:15672  (guest / guest)

# 2. Start the API (terminal 1)
npm run api            # http://localhost:3000

# 3. Start the worker (terminal 2)
npm run worker
```

**Submit a sample payload and poll for status (terminal 3):**
```bash
curl -i -XPOST http://localhost:3000/api/jobs \
  -H 'content-type: application/json' \
  -d '{"customer":"Alice","items":[{"sku":"SKU-1","qty":2}]}'
# -> HTTP/1.1 202 Accepted   {"jobId":"<uuid>","status":"queued"}

curl http://localhost:3000/api/jobs/<uuid>      # queued / processing
sleep 5
curl http://localhost:3000/api/jobs/<uuid>      # completed
```

Dashboard: open http://localhost:3000. Automated checks: `npm run qa` (API and worker must be running).

**API**

| Method | Path | Result |
|---|---|---|
| POST | `/api/jobs` body `{customer, items:[{sku,qty}], simulate?}` | `202 {jobId,status}`, `400` invalid, `503` broker unavailable |
| GET | `/api/jobs/:id` | `200` with status `queued`/`processing`/`completed`/`failed`, `404` unknown |

`simulate: "transient"` fails the first attempt (retry demo). `simulate: "permanent"` always fails and ends in the DLQ.

**Config (env vars):** `PREFETCH` (1), `MAX_ATTEMPTS` (3), `WORK_MIN_MS` (3000), `WORK_MAX_MS` (5000), `RETRY_DELAY_MS` (1000), `AMQP_URL`, `REDIS_URL`, `PORT`.

## 3. AI Disclosure & Prompt Appendix

**AI tool used:** Kiro (Kiro IDE agent). The underlying model was selected dynamically by the tool ("Auto"), so the specific model is not known.

**Prompts submitted:** <!-- STUDENT: replace/extend with your exact prompts and any other AI tool you used -->

This can be found in the PROMTP_LOG.md

Follow-up prompts:
1. "Show a diagram of your decoupled architecture ... Make me a simple script to be able to do this" (video walkthrough script, saved as `VIDEO_SCRIPT.md`)
2. "make the UI look nicer"
3. "GitHub Repository README.md Requirements ..." (this README)

**What the AI produced correctly** (verified by running it, see section 4):
- A real external broker (RabbitMQ in Docker) with the API and worker as separate processes. No in-memory array "queue".
- `202 Accepted` returned after the broker's publisher confirm, without waiting for the worker.
- Manual acknowledgments (`noAck: false`), with ACK only after the job is marked `completed`.
- Durable exchange and queue, `persistent: true` messages, named volumes for RabbitMQ and Redis.
- A dead-letter exchange and queue, a retry cap, and `prefetch` for controlled concurrency.
- A shared Redis status store, so the worker's updates are visible to the API.
- Idempotent consumption: completed jobs are acked and skipped, and the side effect is guarded by a Redis `SET NX`.

**Messaging flaws found in the AI output and patched manually:**

> False flag set to true premticely causing messages to crash the whole thing.

**Known limitations in the delivered code (from my own audit, see `AUDIT.md`):**
- The retry delay sleeps inside the worker, which holds the prefetch slot. A TTL/delay queue would be better.
- The status write and the publish are not atomic. A failed publish returns 503 but leaves a `queued` record.
- Two workers handling the same job at the same time could still race on the duplicate check. At-least-once delivery relies on the Redis `SET NX` guard for the side effect.
- Redis status entries expire after 24 hours.

## 4. QA Test Summary

Results from `npm run qa` plus manual tests, run on macOS with Node 24 and Docker. Re-run and show them live in the video.

### 1. Asynchronous decoupling
- [x] `POST /api/jobs` returns `202 Accepted` with a unique job ID. Measured 55.2 ms (< 100 ms).
- [x] The UI shows `queued`/`processing` without blocking.
- [x] After the 3-5 s worker delay, polling shows `completed`. Measured 5.0 s.

### 2. Burst traffic & queue buffering
- [x] 8 jobs fired concurrently. All returned 202 with unique IDs.
- [x] All 8 reached `completed`, processed one at a time (`prefetch=1`) with no API or worker crash.
- [ ] Capture the queue depth in the RabbitMQ UI (Queues tab) during your recording.

### 3. Worker resilience & crash recovery
- [x] Worker killed with `kill -9` while processing a job.
- [x] Two new jobs submitted while the worker was down. Both returned 202. RabbitMQ showed 3 messages ready (the killed job was returned to the queue, unacked).
- [x] Worker restarted. All 3 jobs completed with 0 lost.

### 4. Failure handling
- [x] A transient failure was retried and completed (attempts = 2).
- [x] A permanent failure ended as `failed` after 3 attempts and landed in `orders.fulfillment.dlq`.
- [x] A malformed message (`not json{`) published directly to the broker was logged as `POISON`, NACKed with `requeue=false`, and moved to the DLQ.
- [x] Invalid body returned `400`. Unknown job ID returned `404`.

### 5. Browser console & terminal health
- [ ] DevTools Network tab: `POST` 202 then `GET` 200 polls (check this in your recording).
- [x] API log shows `PUBLISHED job=...`. Worker log shows `CONSUMED`, `FULFILLED`, and `ACK job=...`.
- [ ] Broker restart durability (`docker compose restart rabbitmq` with messages queued) was not tested by me. Test it if you want to claim it.

## 5. Other docs
- [AUDIT.md](AUDIT.md): messaging architecture audit checklist and limitations.
- [VIDEO_SCRIPT.md](VIDEO_SCRIPT.md): timed walkthrough script.
- [PROMPT_LOG.md](PROMPT_LOG.md): prompt log (fill in or delete; this README's section 3 is the primary record).
