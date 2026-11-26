import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const comparison = fileURLToPath(new URL('./compare.mjs', import.meta.url));

function startTarget(latency, failEvery = Infinity) {
  let requests = 0;
  const server = createServer(async (req, res) => {
    if (req.method !== 'GET' || req.url !== '/checkout') {
      res.writeHead(404).end();
      return;
    }
    const status = ++requests % failEvery === 0 ? 503 : 200;
    await delay(latency);
    res.writeHead(status, { 'Content-Type': 'application/json' }).end('{"order_id":1}');
  });
  return server.listen(0, '127.0.0.1');
}

const baseline = startTarget(15);
const candidate = startTarget(95, 5);
try {
  await Promise.all([once(baseline, 'listening'), once(candidate, 'listening')]);
  const target = (server) => 'http://127.0.0.1:' + server.address().port + '/checkout';
  const duration = process.env.COMPARE_DEMO_SECONDS ?? '4';
  const { stdout } = await run(process.execPath, [comparison], {
    env: { ...process.env, BASELINE_URL: target(baseline), CANDIDATE_URL: target(candidate),
      COMPARE_RATE: '5', COMPARE_DURATION: duration, COMPARE_VERIFY_RETRY: '1' },
  });
  process.stdout.write(stdout);
  const directory = stdout.match(/^Comparison files: (.+)$/m)?.[1];
  assert.ok(directory);
  const result = JSON.parse(await readFile(join(directory, 'report.json'), 'utf8'));
  assert.equal(result.route, '/checkout');
  assert.ok(result.candidate.statistics.summary.p95.lower_ms - result.baseline.p95Ms >= 40,
    'demonstration must detect the slowdown');
  assert.equal(result.baseline.failures, 0);
  assert.equal(result.candidate.failures, Math.floor(result.candidate.count / 5));
  for (const arm of [result.baseline, result.candidate]) {
    assert.ok(arm.count >= 20);
    assert.equal(arm.dropped, 0);
    assert.equal(arm.duplicateVerified, true);
    assert.equal(arm.status, 'complete');
    assert.match(arm.runId, /^[\da-f-]{36}$/);
  }
  console.log('Откройте ' + join(directory, 'index.html'));
  console.log('Страница сравнения: /runs?' + new URLSearchParams({
    baseline: result.baseline.runId, candidate: result.candidate.runId,
  }));
} catch (error) {
  process.stderr.write(error.stderr ?? '');
  console.error(error.message);
  process.exitCode = 1;
} finally {
  baseline.close();
  candidate.close();
}
