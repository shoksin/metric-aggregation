export function measurementWindow(startedAt, warmupSeconds, durationSeconds) {
  const from = startedAt + warmupSeconds * 1000;
  return { from, to: from + durationSeconds * 1000 };
}

export function insideWindow(time, window) {
  return time >= window.from && time < window.to;
}

function percentile(sorted, rank) {
  if (sorted.length === 0) return null;
  const offset = (sorted.length - 1) * rank;
  const lo = Math.floor(offset);
  const hi = Math.ceil(offset);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (offset - lo);
}

export function summarizeMeasurement(config, attempts, dropped, window) {
  const measured = {
    from: new Date(window.from).toISOString(),
    to: new Date(window.to).toISOString(),
    plannedBatches: config.rate * config.durationSeconds,
    attemptedBatches: 0,
    droppedIterations: dropped,
    byHTTPStatus: {},
    confirmedBatches: 0,
    rejectedBatches: 0,
    uncertainBatches: 0,
  };
  const completed = [];
  for (const attempt of attempts) {
    if (!insideWindow(attempt.startedAtMs, window)) continue;
    measured.attemptedBatches++;
    measured.byHTTPStatus[attempt.status] = (measured.byHTTPStatus[attempt.status] ?? 0) + 1;
    if (attempt.result === 'applied' || attempt.result === 'duplicate') {
      measured.confirmedBatches++;
      completed.push(attempt.durationMs);
    } else if (attempt.result === 'rejected') {
      measured.rejectedBatches++;
    } else if (attempt.result === 'unknown') {
      measured.uncertainBatches++;
    }
  }
  completed.sort((a, b) => a - b);
  const batch = config.batchSize;
  const seconds = config.durationSeconds;
  measured.confirmedSamples = measured.confirmedBatches * batch;
  measured.offeredSamplesPerSecond = (measured.attemptedBatches + dropped) * batch / seconds;
  measured.confirmedSamplesPerSecond = measured.confirmedSamples / seconds;
  measured.rejectedSamplesPerSecond = measured.rejectedBatches * batch / seconds;
  measured.unsuccessfulPercent = measured.attemptedBatches === 0 ? null
    : 100 * (measured.attemptedBatches - measured.confirmedBatches) / measured.attemptedBatches;
  measured.latencyMs = {
    p50: percentile(completed, 0.50), p95: percentile(completed, 0.95), p99: percentile(completed, 0.99),
  };
  return measured;
}
