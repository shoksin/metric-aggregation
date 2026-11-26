export const metricName = 'request_duration_ms';

export function seriesRoute(series) {
  return `/series/${series}`;
}

function mix(value) {
  value = Math.imul(value ^ (value >>> 16), 0x7feb352d);
  value = Math.imul(value ^ (value >>> 15), 0x846ca68b);
  return (value ^ (value >>> 16)) >>> 0;
}

// Each iteration is a pure function of its ordinal and the saved manifest.
export function makeBatch(config, iteration) {
  const batchId = `${config.runId.slice(0, 24)}${iteration.toString(16).padStart(12, '0')}`;
  const offset = Math.floor(iteration * 1000 / config.rate);
  const timestamp = new Date(config.eventStartMs + offset).toISOString();
  const samples = [];
  for (let point = 0; point < config.batchSize; point++) {
    const index = iteration * config.batchSize + point;
    const random = mix(index ^ config.seed);
    const series = config.distribution === 'hot'
      ? (index % 10 < 9 ? 0 : 1 + random % (config.seriesCount - 1))
      : random % config.seriesCount;
    samples.push({
      name: metricName,
      labels: { service: config.service, route: seriesRoute(series) },
      timestamp,
      value: 1 + mix(random ^ 0x9e3779b9) % 1000,
    });
  }
  return { batch_id: batchId, samples };
}

export function classifyResponse(batchId, status, body) {
  if (status === 200 && body?.batch_id === batchId &&
      (body.result === 'applied' || body.result === 'duplicate')) {
    return body.result;
  }
  if (status === 409) return 'conflict';
  if ([400, 413, 422, 429].includes(status)) return 'rejected';
  return 'unknown';
}
