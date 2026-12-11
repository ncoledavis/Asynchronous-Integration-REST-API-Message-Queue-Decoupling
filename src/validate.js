// Shared by API (reject with 400) and worker (poison pill -> DLQ).
function validateOrder(o) {
  const errors = [];
  if (!o || typeof o !== 'object') return ['body must be an object'];
  if (typeof o.customer !== 'string' || !o.customer.trim()) errors.push('customer is required');
  if (!Array.isArray(o.items) || o.items.length === 0) errors.push('items must be a non-empty array');
  else o.items.forEach((it, i) => {
    if (!it || typeof it.sku !== 'string' || !it.sku) errors.push(`items[${i}].sku required`);
    if (!Number.isInteger(it?.qty) || it.qty < 1) errors.push(`items[${i}].qty must be a positive integer`);
  });
  if (o.simulate !== undefined && !['transient', 'permanent'].includes(o.simulate))
    errors.push('simulate must be "transient" or "permanent"');
  return errors;
}
module.exports = { validateOrder };
