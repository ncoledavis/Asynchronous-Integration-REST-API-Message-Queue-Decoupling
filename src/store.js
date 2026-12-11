const Redis = require('ioredis');
const c = require('./config');

const redis = new Redis(c.redisUrl);
const key = (id) => `job:${id}`;

async function setStatus(id, status, extra = {}) {
  const fields = { status, updatedAt: new Date().toISOString(), ...extra };
  await redis.hset(key(id), fields);
  await redis.expire(key(id), c.statusTtlSec);
}

async function getJob(id) {
  const j = await redis.hgetall(key(id));
  return Object.keys(j).length ? j : null;
}

// Atomic "first writer wins" guard for the business side effect (idempotency).
async function claimEffect(id) {
  return (await redis.set(`effect:${id}`, '1', 'EX', c.statusTtlSec, 'NX')) === 'OK';
}

module.exports = { redis, setStatus, getJob, claimEffect };
