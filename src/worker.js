const c = require('./config');
const { connect, publish, log } = require('./broker');
const store = require('./store');
const { validateOrder } = require('./validate');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const WID = `worker-${process.pid}`;

(async () => {
  const { ch } = await connect(WID);
  await ch.prefetch(c.prefetch); // controlled concurrency: at most N unacked messages
  log(WID, `waiting for messages on ${c.queue} (prefetch=${c.prefetch})`);

  // noAck:false => manual acknowledgments. Unacked messages are redelivered if we crash.
  await ch.consume(c.queue, async (msg) => {
    if (!msg) return;

    // 1. Parse + validate. A malformed payload can never succeed -> NACK without requeue -> DLQ.
    let job;
    try {
      job = JSON.parse(msg.content.toString());
      const errors = validateOrder(job);
      if (!job.jobId) errors.push('jobId missing');
      if (errors.length) throw new Error(errors.join('; '));
    } catch (e) {
      log(WID, `POISON message -> NACK(requeue=false) -> DLQ: ${e.message}`);
      return ch.nack(msg, false, false);
    }

    const attempt = (msg.properties.headers?.['x-attempt'] || 0) + 1;
    try {
      // 2. Idempotency: redelivery of an already-completed job is acked and skipped.
      const existing = await store.getJob(job.jobId);
      if (existing?.status === 'completed') {
        log(WID, `DUPLICATE job=${job.jobId} already completed -> ACK (skipped)`);
        return ch.ack(msg);
      }

      await store.setStatus(job.jobId, 'processing', { attempts: attempt, worker: WID });
      log(WID, `CONSUMED job=${job.jobId} attempt=${attempt}`);

      // 3. Simulated work.
      await sleep(c.workMinMs + Math.random() * (c.workMaxMs - c.workMinMs));
      if (job.simulate === 'permanent') throw new Error('simulated permanent failure');
      if (job.simulate === 'transient' && attempt < 2) throw new Error('simulated transient failure');

      // 4. Side effect guarded by an atomic claim so it happens exactly once per job.
      if (await store.claimEffect(job.jobId)) log(WID, `FULFILLED job=${job.jobId} (side effect applied once)`);
      else log(WID, `side effect for job=${job.jobId} already applied, not repeating`);

      await store.setStatus(job.jobId, 'completed', { completedAt: new Date().toISOString() });
      ch.ack(msg); // ACK only after success
      log(WID, `ACK job=${job.jobId}`);
    } catch (e) {
      if (attempt >= c.maxAttempts) {
        await store.setStatus(job.jobId, 'failed', { error: e.message, attempts: attempt }).catch(() => {});
        log(WID, `job=${job.jobId} failed after ${attempt} attempts (${e.message}) -> NACK(requeue=false) -> DLQ`);
        return ch.nack(msg, false, false);
      }
      // Transient: republish with attempt counter after a delay, then ack the original.
      await store.setStatus(job.jobId, 'queued', { error: e.message, attempts: attempt }).catch(() => {});
      log(WID, `job=${job.jobId} attempt ${attempt} failed (${e.message}) -> retry in ${c.retryDelayMs}ms`);
      await sleep(c.retryDelayMs);
      try {
        await publish(ch, job, { 'x-attempt': attempt });
        ch.ack(msg);
      } catch (pe) {
        log(WID, `republish failed (${pe.message}) -> NACK(requeue=true)`);
        ch.nack(msg, false, true);
      }
    }
  }, { noAck: false });

  process.on('SIGINT', () => { log(WID, 'SIGINT'); process.exit(0); });
})();
