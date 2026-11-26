import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { createGunzip } from 'node:zlib';

import { renderComparison } from './compare-report.mjs';
import { recoverBatch } from './verify.mjs';
import { metricName } from './workload.mjs';

const minuteMilliseconds = 60_000;
const maxBatchSamples = 200;
const scenario = fileURLToPath(new URL('./compare.js', import.meta.url));
const routePattern = /^\/(?:[a-zA-Z0-9._~-]+(?:\/[a-zA-Z0-9._~-]+)*)?$/;

function webURL(name, raw) {
  const url = new URL(raw);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.hash) {
    throw new Error(name + ' must be an HTTP(S) URL without credentials or fragments');
  }
  return url;
}

function integer(name, fallback, max) {
  const raw = process.env[name] ?? String(fallback);
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value < 1 || value > max) {
    throw new Error(name + ' must be an integer in [1, ' + max + ']');
  }
  return value;
}

function configuration() {
  const baseline = webURL('BASELINE_URL', process.env.BASELINE_URL);
  const candidate = webURL('CANDIDATE_URL', process.env.CANDIDATE_URL);
  const collector = webURL('METRICSD_URL', process.env.METRICSD_URL ?? 'http://127.0.0.1:8080');
  if (baseline.origin === candidate.origin || baseline.pathname !== candidate.pathname ||
      baseline.search !== candidate.search || !routePattern.test(baseline.pathname) ||
      baseline.pathname.length > 128 || collector.pathname !== '/' || collector.search) {
    throw new Error('Use two distinct origins with the same route and query, and a collector origin');
  }
  const rate = integer('COMPARE_RATE', 10, 500);
  const duration = integer('COMPARE_DURATION', 15, 600);
  if (rate * duration > 60_000) throw new Error('Comparison is limited to 60000 requests per version');
  // Keep the request shape comparable without storing query values in the registry.
  const scenarioName = baseline.search
    ? 'single-get@' + createHash('sha256').update(baseline.search).digest('hex')
    : 'single-get';
  return { baseline, candidate, collector: collector.origin, route: baseline.pathname, rate, duration, scenarioName };
}

function runK6(target, config, raw, summary) {
  const executable = process.env.K6_BINARY ?? 'k6';
  const args = ['run', '--quiet', '--no-color', '--out', 'json=' + raw,
    '--summary-export', summary, scenario];
  return new Promise((resolveRun, reject) => {
    const child = spawn(executable, args, {
      env: { ...process.env, COMPARE_TARGET: target.href,
        COMPARE_RATE: String(config.rate), COMPARE_DURATION: String(config.duration) },
      stdio: 'inherit',
    });
    child.once('error', reject);
    child.once('exit', (code, signal) => {
      if (code === 0) resolveRun();
      else reject(new Error('k6 failed: ' + (signal ?? code)));
    });
  });
}

function time(milliseconds) {
  return new Date(milliseconds).toISOString().replace('.000Z', 'Z');
}

function minute(milliseconds) {
  return Math.floor(milliseconds / minuteMilliseconds) * minuteMilliseconds;
}

async function measure(config, target, directory, label) {
  const raw = join(directory, label + '.json.gz');
  const summaryFile = join(directory, label + '-summary.json');
  await runK6(target, config, raw, summaryFile);
  const summary = JSON.parse(await readFile(summaryFile, 'utf8'));
  const samples = [];
  const file = createReadStream(raw);
  const json = createGunzip();
  file.on('error', (error) => json.destroy(error));
  file.pipe(json);
  const lines = createInterface({ input: json, crlfDelay: Infinity });
  for await (const line of lines) {
    const record = JSON.parse(line);
    if (record.metric !== 'http_req_duration' || record.type !== 'Point') continue;
    const { time: timestamp, value, tags } = record.data;
    const status = Number(tags?.status);
    const validStatus = Number.isInteger(status) && (status === 0 || (status >= 100 && status <= 599));
    if (!Number.isFinite(Date.parse(timestamp)) || !Number.isFinite(value) || value < 0 || !validStatus) {
      throw new Error(label + ': invalid k6 measurement');
    }
    samples.push({ timestamp: new Date(timestamp).toISOString(), value: Math.round(value), status });
  }
  const dropped = summary.metrics.dropped_iterations?.count ?? 0;
  if (!samples.length || samples.length !== summary.metrics.http_reqs?.count ||
      samples.length !== summary.metrics.iterations?.count) {
    throw new Error(label + ': k6 report does not match the expected requests');
  }
  return { label, samples, dropped };
}

async function submit(collector, runPath, body, id) {
  const attempts = await recoverBatch(collector, id, body, fetch, runPath + '/batches');
  const result = attempts.at(-1).result;
  if (result !== 'applied' && result !== 'duplicate') {
    throw new Error('Collector did not confirm batch ' + id + ': ' + result);
  }
  return result;
}

async function collectorJSON(config, path, data) {
  const options = { redirect: 'error', signal: AbortSignal.timeout(5000) };
  if (data !== undefined) {
    options.method = 'PUT';
    options.headers = { 'Content-Type': 'application/json' };
    options.body = JSON.stringify(data);
  }
  const response = await fetch(config.collector + path, options);
  if (!response.ok) {
    const reason = await response.json().catch(() => null);
    throw new Error(path + ': HTTP ' + response.status + (reason?.code ? ' (' + reason.code + ')' : ''));
  }
  return response.json();
}

async function upload(config, path, service, samples) {
  let duplicateVerified = false;
  for (let offset = 0; offset < samples.length; offset += maxBatchSamples) {
    const id = randomUUID();
    const points = samples.slice(offset, offset + maxBatchSamples).map(({ timestamp, value, status }) => ({
      name: metricName, labels: { service, route: config.route }, timestamp, value, http_status: status,
    }));
    const body = JSON.stringify({ batch_id: id, samples: points });
    await submit(config.collector, path, body, id);
    if (offset === 0 && process.env.COMPARE_VERIFY_RETRY === '1') {
      duplicateVerified = (await submit(config.collector, path, body, id)) === 'duplicate';
      if (!duplicateVerified) throw new Error('Collector failed to recognize the repeated batch');
    }
  }
  return duplicateVerified;
}

function verifyProfile(stats, samples, label) {
  const failures = samples.reduce((total, { status }) => total + Number(status < 200 || status >= 300), 0);
  const values = samples.map(({ value }) => value).sort((a, b) => a - b);
  const p95 = values[Math.ceil(values.length * 0.95) - 1];
  const range = stats?.p95;
  if (stats?.count !== samples.length || stats.histogram_count !== samples.length ||
      stats.status_samples !== samples.length || stats.failed_samples !== failures ||
      stats.error_rate !== failures / samples.length ||
      !range || !(range.lower_ms <= p95 && p95 <= range.upper_ms)) {
    throw new Error(label + ': server histogram or error rate differs from the k6 data');
  }
  return p95;
}

async function publish(config, measured, directory) {
  const { label, samples, dropped } = measured;
  const runId = randomUUID();
  const service = 'compare-' + runId;
  const path = '/v1/runs/' + runId;
  const spec = {
    revision: process.env[label === 'baseline' ? 'BASELINE_REVISION' : 'CANDIDATE_REVISION'] ?? label,
    scenario: config.scenarioName, route: config.route, environment: process.env.COMPARE_ENVIRONMENT ?? 'local',
    rate: config.rate, duration_seconds: config.duration, warmup_seconds: 0,
  };
  let expectedSum = 0;
  let earliest = Infinity;
  let latest = -Infinity;
  const byMinute = new Map();
  for (const sample of samples) {
    const at = Date.parse(sample.timestamp);
    earliest = Math.min(earliest, at);
    latest = Math.max(latest, at);
    expectedSum += sample.value;
    const start = minute(at);
    if (!byMinute.has(start)) byMinute.set(start, []);
    byMinute.get(start).push(sample);
  }
  const result = {
    expected_samples: samples.length, expected_sum_ms: expectedSum, dropped_iterations: dropped,
  };
  await writeFile(join(directory, label + '-run.json'), JSON.stringify({ run_id: runId, spec, result }, null, 2) + '\n');
  await collectorJSON(config, path, spec);
  let duplicateVerified;
  try {
    duplicateVerified = await upload(config, path, service, samples);
  } catch (error) {
    try {
      await collectorJSON(config, path + '/result', result);
    } catch (finishError) {
      throw new Error(label + ': ' + error.message + '; finalization: ' + finishError.message);
    }
    throw error;
  }

  const stored = await collectorJSON(config, path + '/result', result);
  const query = new URLSearchParams({
    from: time(minute(earliest)), to: time(minute(latest) + minuteMilliseconds),
  });
  const [windows, statistics] = await Promise.all([
    collectorJSON(config, path + '/windows?' + query),
    collectorJSON(config, path + '/statistics'),
  ]);
  const count = windows.reduce((total, window) => total + BigInt(window.count), 0n);
  const sum = windows.reduce((total, window) => total + BigInt(window.sum), 0n);
  if (count !== BigInt(samples.length) || sum !== BigInt(expectedSum) ||
      stored.accepted_samples !== samples.length || stored.accepted_sum_ms !== expectedSum ||
      stored.status !== (dropped === 0 ? 'complete' : 'incomplete')) {
    throw new Error(label + ': collector totals differ from the k6 data');
  }
  if (statistics.run_id !== runId || statistics.windows.length !== byMinute.size) {
    throw new Error(label + ': server histogram has unexpected windows');
  }
  for (const window of statistics.windows) {
    const start = Date.parse(window.start);
    verifyProfile(window, byMinute.get(start) ?? [], label + ' ' + window.start);
    byMinute.delete(start);
  }
  const referenceP95Ms = verifyProfile(statistics.summary, samples, label);
  return {
    runId, service, status: stored.status, count: Number(count), dropped, duplicateVerified, windows, statistics,
    averageMs: Number(sum) / Number(count),
    p95Ms: statistics.summary.p95.upper_ms, referenceP95Ms,
    failures: statistics.summary.failed_samples, errorRate: statistics.summary.error_rate,
  };
}

async function main() {
  const config = configuration();
  const directory = resolve(process.env.COMPARE_RESULTS_DIR ?? 'results/compare', randomUUID());
  await mkdir(directory, { recursive: true });
  console.log('Comparison files: ' + directory);
  // Run each version in isolation. Upload after both measurements so it does not affect the test.
  const baseline = await measure(config, config.baseline, directory, 'baseline');
  const candidate = await measure(config, config.candidate, directory, 'candidate');
  const uploads = await Promise.allSettled([publish(config, baseline, directory), publish(config, candidate, directory)]);
  const errors = uploads.filter((upload) => upload.status === 'rejected');
  if (errors.length) throw new Error(errors.map(({ reason }) => reason.message).join('\n'));
  const report = { route: config.route, rate: config.rate, duration: config.duration,
    baseline: uploads[0].value, candidate: uploads[1].value };
  await writeFile(join(directory, 'report.json'), JSON.stringify(report, null, 2) + '\n');
  await writeFile(join(directory, 'index.tmp'), renderComparison(report));
  await rename(join(directory, 'index.tmp'), join(directory, 'index.html'));
}

main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
