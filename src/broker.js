const amqp = require('amqplib');
const c = require('./config');

const log = (svc, msg) => console.log(`${new Date().toISOString()} [${svc}] ${msg}`);

// Connects with retry, declares topology (idempotent), returns a confirm channel.
async function connect(svc) {
  for (let i = 1; ; i++) {
    try {
      const conn = await amqp.connect(c.amqpUrl);
      conn.on('error', (e) => log(svc, `amqp connection error: ${e.message}`));
      conn.on('close', () => { log(svc, 'amqp connection closed, exiting'); process.exit(1); });
      const ch = await conn.createConfirmChannel();

      // Dead-letter topology: rejected/poison messages are routed here.
      await ch.assertExchange(c.dlx, 'direct', { durable: true });
      await ch.assertQueue(c.dlq, { durable: true });
      await ch.bindQueue(c.dlq, c.dlx, c.routingKey);

      // Main topology: durable exchange + durable queue with DLX.
      await ch.assertExchange(c.exchange, 'direct', { durable: true });
      await ch.assertQueue(c.queue, {
        durable: true,
        deadLetterExchange: c.dlx,
        deadLetterRoutingKey: c.routingKey,
      });
      await ch.bindQueue(c.queue, c.exchange, c.routingKey);
      return { conn, ch };
    } catch (e) {
      log(svc, `broker not ready (attempt ${i}): ${e.message}`);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

// Publish a persistent message and resolve only after the broker confirms it.
function publish(ch, payload, headers = {}) {
  return new Promise((resolve, reject) => {
    ch.publish(
      c.exchange, c.routingKey, Buffer.from(JSON.stringify(payload)),
      { persistent: true, contentType: 'application/json', messageId: payload.jobId, headers },
      (err) => (err ? reject(err) : resolve()),
    );
  });
}

module.exports = { connect, publish, log };
