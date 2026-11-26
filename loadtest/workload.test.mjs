import assert from 'node:assert/strict';
import { test } from 'node:test';

import { measurementWindow, summarizeMeasurement } from './measurement.mjs';
import { classifyResponse, makeBatch } from './workload.mjs';
import { recoverBatch, referenceWindows, verifyWindows } from './verify.mjs';

const config = {
  runId: '346731da-fbd9-4fc4-9e8a-48b1ccf81ff1',
  service: 'load-test',
  baseURL: 'http://localhost:8080',
  eventStartMs: Date.parse('2026-11-26T09:00:59.500Z'),
  durationSeconds: 2,
  rate: 1,
  batchSize: 10,
  seriesCount: 2,
  seed: 20261126,
  distribution: 'hot',
};

test('batch generation is independent of VU order and produces valid unique IDs', () => {
  const first = JSON.stringify(makeBatch(config, 0));
  const second = makeBatch(config, 1);
  assert.equal(JSON.stringify(makeBatch(config, 0)), first);
  assert.match(second.batch_id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.notEqual(makeBatch(config, 0).batch_id, second.batch_id);
  assert.equal(second.samples.filter((sample) => sample.labels.route === '/series/0').length, 9);
  assert.equal(second.samples[0].timestamp, '2026-11-26T09:01:00.500Z');
});

test('503 remains unknown and recovery sends exactly the original bytes', async () => {
  const batch = makeBatch(config, 0);
  const original = JSON.stringify(batch);
  assert.equal(classifyResponse(batch.batch_id, 503), 'unknown');
  assert.equal(classifyResponse(batch.batch_id, 429), 'rejected');
  assert.equal(classifyResponse(batch.batch_id, 200, { batch_id: 'wrong', result: 'applied' }), 'unknown');

  const sent = [];
  const recovered = await recoverBatch(config.baseURL, batch.batch_id, original, async (_, request) => {
    sent.push(request.body);
    if (sent.length === 1) throw new Error('lost response');
    return Response.json({ batch_id: batch.batch_id, result: 'duplicate' });
  });
  assert.deepEqual(sent, [original, original]);
  assert.deepEqual(recovered.map(({ result }) => result), ['unknown', 'duplicate']);
});

test('verification checks confirmed windows and also detects extra rows in empty series', async () => {
  const expected = referenceWindows(config, [0, 1]);
  assert.deepEqual(expected.get('/series/0').map((window) => [window.start, window.count]), [
    ['2026-11-26T09:00:00Z', '9'],
    ['2026-11-26T09:01:00Z', '9'],
  ]);
  const fakeServer = async (url) => expected.get(new URL(url).searchParams.get('route'));
  const passing = await verifyWindows(config, [0, 1], fakeServer);
  assert.equal(passing.mismatchCount, 0);

  const brokenAvg = await verifyWindows(config, [0, 1], async (url) => {
    const windows = await fakeServer(url);
    return [{ ...windows[0], avg: '0.000' }, ...windows.slice(1)];
  });
  assert.equal(brokenAvg.mismatchCount, 2);

  const extraRows = await verifyWindows(config, [], fakeServer);
  assert.equal(extraRows.mismatchCount, 2);
});

test('measurement excludes warmup and starts at the inclusive boundary', () => {
  const window = measurementWindow(1000, 1, 2);
  const example = (startedAtMs, durationMs, result = 'applied', status = 200) =>
    ({ startedAtMs, durationMs, result, status });
  const measured = summarizeMeasurement({ rate: 2, durationSeconds: 2, batchSize: 10 }, [
    example(1999, 150),
    example(2000, 20),
    example(3000, 40),
    example(3999, 1, 'rejected', 429),
    example(4000, 200),
  ], 1, window);
  assert.equal(measured.attemptedBatches, 3);
  assert.equal(measured.confirmedSamples, 20);
  assert.equal(measured.offeredSamplesPerSecond, 20);
  assert.equal(measured.confirmedSamplesPerSecond, 10);
  assert.equal(measured.rejectedSamplesPerSecond, 5);
  assert.deepEqual(measured.byHTTPStatus, { 200: 2, 429: 1 });
  assert.deepEqual(measured.latencyMs, { p50: 30, p95: 39, p99: 39.8 });
});
