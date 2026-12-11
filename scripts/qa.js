// Automated checks for QA items 1 and 2. Run with API + worker up: npm run qa
const base = process.env.BASE || 'http://localhost:3000';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let fails = 0;
const check = (name, ok, extra = '') => { console.log(`${ok ? 'PASS' : 'FAIL'}  ${name} ${extra}`); if (!ok) fails++; };
const body = (n, extra = {}) => JSON.stringify({ customer: `qa-${n}`, items: [{ sku: 'SKU-1', qty: 1 }], ...extra });
const post = async (b) => {
  const t = performance.now();
  const r = await fetch(base + '/api/jobs', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: b });
  return { r, ms: performance.now() - t, j: await r.json() };
};
async function waitFor(id, want, timeoutMs = 60000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const j = await (await fetch(`${base}/api/jobs/${id}`)).json();
    if (want.includes(j.status)) return j;
    await sleep(500);
  }
  return { status: 'timeout' };
}
(async () => {
  console.log('== 1. Async decoupling');
  const a = await post(body(0));
  check('POST returns 202', a.r.status === 202);
  check('latency < 100ms', a.ms < 100, `(${a.ms.toFixed(1)}ms)`);
  check('has jobId', !!a.j.jobId);
  const t0 = Date.now();
  const done = await waitFor(a.j.jobId, ['completed']);
  check('job completes', done.status === 'completed', `(${((Date.now() - t0) / 1000).toFixed(1)}s)`);

  console.log('== 2. Burst of 8');
  const burst = await Promise.all([...Array(8)].map((_, i) => post(body(i + 1))));
  check('all burst requests 202', burst.every((b) => b.r.status === 202));
  const ids = new Set(burst.map((b) => b.j.jobId));
  check('unique ids', ids.size === 8);
  const results = await Promise.all([...ids].map((id) => waitFor(id, ['completed'])));
  check('all burst jobs completed', results.every((j) => j.status === 'completed'));

  console.log('== 3. Validation / poison handling');
  const bad = await post(JSON.stringify({ customer: '' }));
  check('invalid body -> 400', bad.r.status === 400);
  const nf = await fetch(`${base}/api/jobs/does-not-exist`);
  check('unknown id -> 404', nf.status === 404);

  console.log('== 4. Retry + DLQ');
  const tr = await post(body('t', { simulate: 'transient' }));
  const trDone = await waitFor(tr.j.jobId, ['completed', 'failed']);
  check('transient failure retried then completed', trDone.status === 'completed' && Number(trDone.attempts) >= 2, `(attempts=${trDone.attempts})`);
  const pe = await post(body('p', { simulate: 'permanent' }));
  const peDone = await waitFor(pe.j.jobId, ['failed']);
  check('permanent failure -> failed (DLQ)', peDone.status === 'failed');

  console.log(fails ? `\n${fails} FAILED` : '\nALL PASSED');
  process.exit(fails ? 1 : 0);
})();
