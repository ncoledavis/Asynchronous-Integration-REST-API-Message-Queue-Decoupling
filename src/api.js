const express = require('express');
const path = require('path');
const { randomUUID } = require('crypto');
const c = require('./config');
const { connect, publish, log } = require('./broker');
const store = require('./store');
const { validateOrder } = require('./validate');

(async () => {
  const { ch } = await connect('api');
  const app = express();
  app.use(express.json({ limit: '100kb' }));
  app.use(express.static(path.join(__dirname, '..', 'public')));

  // Ingress: validate -> persist "queued" -> publish (confirmed) -> 202. Never waits for the worker.
  app.post('/api/jobs', async (req, res) => {
    const errors = validateOrder(req.body);
    if (errors.length) return res.status(400).json({ errors });

    const jobId = randomUUID();
    const { customer, items, simulate } = req.body;
    const payload = { jobId, customer: customer.trim(), items, ...(simulate && { simulate }) };
    try {
      await store.setStatus(jobId, 'queued', { customer: payload.customer, attempts: 0, createdAt: new Date().toISOString() });
      await publish(ch, payload);
      log('api', `PUBLISHED job=${jobId} customer=${payload.customer}`);
      res.status(202).location(`/api/jobs/${jobId}`).json({ jobId, status: 'queued' });
    } catch (e) {
      log('api', `publish failed job=${jobId}: ${e.message}`);
      res.status(503).json({ error: 'queue unavailable, try again' });
    }
  });

  app.get('/api/jobs/:id', async (req, res) => {
    const job = await store.getJob(req.params.id);
    if (!job) return res.status(404).json({ error: 'job not found' });
    res.json({ jobId: req.params.id, ...job });
  });

  app.listen(c.port, () => log('api', `listening on http://localhost:${c.port}`));
})();
