import { setTimeout as delay } from 'node:timers/promises';

import { classifyResponse, makeBatch, metricName, seriesRoute } from './workload.mjs';

const retryLimit = 3;

export async function recoverBatch(baseURL, batchId, body, send = fetch, path = '/v1/batches') {
  const retries = [];
  for (let i = 0; i < retryLimit; i++) {
    let status = 0;
    let data;
    let error;
    try {
      const response = await send(baseURL + path, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body, redirect: 'manual', signal: AbortSignal.timeout(17_000),
      });
      status = response.status;
      if (status === 200) data = await response.json();
      else await response.body?.cancel();
    } catch (err) {
      error = err.message;
    }
    const result = classifyResponse(batchId, status, data);
    retries.push({ status, result, ...(error ? { error } : {}) });
    if (result === 'applied' || result === 'duplicate' || result === 'conflict') break;
    if (i + 1 < retryLimit) await delay(1000);
  }
  return retries;
}

export function referenceWindows(config, confirmedIterations) {
  const groups = new Map();
  for (const iteration of confirmedIterations) {
    for (const sample of makeBatch(config, iteration).samples) {
      const route = sample.labels.route;
      const start = sample.timestamp.slice(0, 16) + ':00Z';
      if (!groups.has(route)) groups.set(route, new Map());
      const byMinute = groups.get(route);
      const aggregate = byMinute.get(start) ?? { count: 0n, sum: 0n, min: sample.value, max: sample.value };
      aggregate.count++;
      aggregate.sum += BigInt(sample.value);
      aggregate.min = Math.min(aggregate.min, sample.value);
      aggregate.max = Math.max(aggregate.max, sample.value);
      byMinute.set(start, aggregate);
    }
  }

  for (const [route, byMinute] of groups) {
    const windows = [...byMinute.keys()].sort().map((start) => {
      const { count, sum, min, max } = byMinute.get(start);
      // Exact rational rounding to the nearest thousandth, ties upwards.
      const thousandths = (sum * 2000n + count) / (2n * count);
      const avg = `${thousandths / 1000n}.${String(thousandths % 1000n).padStart(3, '0')}`;
      return { start, count: String(count), sum: String(sum), min, max, avg };
    });
    groups.set(route, windows);
  }
  return groups;
}

export function compareWindows(expected, actual) {
  if (!Array.isArray(actual) || expected.length !== actual.length) return false;
  return expected.every((window, i) =>
    actual[i] && Object.entries(window).every(([field, value]) => actual[i][field] === value));
}

export async function verifyWindows(config, confirmedIterations, request) {
  const expected = referenceWindows(config, confirmedIterations);
  const minuteMs = 60_000;
  const start = Math.floor(config.eventStartMs / minuteMs) * minuteMs;
  const last = config.eventStartMs + ((config.warmupSeconds ?? 0) + config.durationSeconds) * 1000;
  const end = (Math.floor(last / minuteMs) + 1) * minuteMs;
  const minute = (ms) => new Date(ms).toISOString().replace('.000Z', 'Z');
  const range = { from: minute(start), to: minute(end) };
  const mismatches = [];
  let mismatchCount = 0;
  let windowsChecked = 0;

  // Keep the verification traffic bounded, including at 10,000 series.
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(8, config.seriesCount) }, async () => {
    while (next < config.seriesCount) {
      const route = seriesRoute(next++);
      const query = new URLSearchParams({
        name: metricName, service: config.service, route, ...range,
      });
      const want = expected.get(route) ?? [];
      const actual = await request(`${config.baseURL}/v1/series/windows?${query}`);
      if (!compareWindows(want, actual)) {
        mismatchCount++;
        if (mismatches.length < 20) mismatches.push({ route, expected: want, actual });
      }
      windowsChecked += want.length;
    }
  }));
  return { range, seriesChecked: config.seriesCount, windowsChecked, mismatchCount, mismatches };
}
