import { spawn, spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createGunzip } from 'node:zlib';
import { fileURLToPath } from 'node:url';

import { insideWindow, measurementWindow, summarizeMeasurement } from './measurement.mjs';
import { makeBatch } from './workload.mjs';
import { recoverBatch, verifyWindows } from './verify.mjs';

const scriptDirectory = fileURLToPath(new URL('.', import.meta.url));
const outcomePrefix = 'attempt ';

function integer(name, fallback, min, max) {
  const raw = process.env[name] ?? String(fallback);
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`${name} must be an integer between ${min} and ${max}`);
  }
  return value;
}

function endpoint(name, fallback) {
  const raw = process.env[name] ?? fallback;
  if (!raw) return null;
  const url = new URL(raw);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password ||
      url.search || url.hash || (url.pathname !== '/')) {
    throw new Error(`${name} must be a base HTTP(S) URL`);
  }
  return url.origin;
}

function configuration() {
  const runId = randomUUID();
  const config = {
    formatVersion: 2,
    runId,
    service: `load-${runId}`,
    baseURL: endpoint('BASE_URL', 'http://127.0.0.1:8080'),
    prometheusURL: endpoint('PROMETHEUS_URL'),
    rate: integer('LOAD_RATE', 5, 1, 100_000),
    durationSeconds: integer('LOAD_DURATION_SECONDS', 6, 1, 86_280),
    warmupSeconds: integer('LOAD_WARMUP_SECONDS', 0, 0, 3600),
    batchSize: integer('LOAD_BATCH_SIZE', 10, 1, 1000),
    seriesCount: integer('LOAD_SERIES_COUNT', 8, 1, 1_000_000),
    seed: integer('LOAD_SEED', 20261126, 0, 0xffffffff),
    distribution: process.env.LOAD_DISTRIBUTION ?? 'uniform',
    preAllocatedVUs: integer('LOAD_PREALLOCATED_VUS', 16, 1, 10_000),
    maxVUs: integer('LOAD_MAX_VUS', 64, 1, 10_000),
    eventStartMs: process.env.LOAD_EVENT_START
      ? Date.parse(process.env.LOAD_EVENT_START)
      : Math.floor(Date.now() / 1000) * 1000 - 15_000,
    revision: process.env.LOAD_REVISION || null,
    nodeVersion: process.version,
  };
  if (!config.baseURL || !Number.isFinite(config.eventStartMs) ||
      config.maxVUs < config.preAllocatedVUs ||
      !['uniform', 'hot'].includes(config.distribution) ||
      (config.distribution === 'hot' && config.seriesCount < 2) ||
      config.warmupSeconds + config.durationSeconds > 86_280 ||
      config.rate * (config.warmupSeconds + config.durationSeconds) * config.batchSize > 2 ** 32) {
    throw new Error('Invalid workload: check the endpoint, event start, VUs, distribution and total points');
  }
  return config;
}

async function request(url) {
  const response = await fetch(url, { redirect: 'error', signal: AbortSignal.timeout(5000) });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`GET ${url}: HTTP ${response.status}`);
  }
  return response;
}

function runK6(executable, directory, config) {
  const args = [
    'run', '--quiet', '--no-color', '--log-format', 'raw',
    '--console-output', join(directory, 'k6-console.log'),
    '--out', `json=${join(directory, 'k6.json.gz')}`,
    '--summary-export', join(directory, 'k6-summary.json'),
    join(scriptDirectory, 'ingest.js'),
  ];
  return new Promise((resolve, reject) => {
    const child = spawn(executable, args, {
      env: { ...process.env, METRICSD_WORKLOAD: JSON.stringify(config) },
      stdio: 'inherit',
    });
    child.once('error', reject);
    child.once('close', (code, signal) => {
      if (code === 0) resolve();
      else reject(new Error(`k6 exited with ${signal ?? code}`));
    });
  });
}

async function readAttempts(path) {
  const attempts = [];
  const lines = createInterface({ input: createReadStream(path), crlfDelay: Infinity });
  for await (const line of lines) {
    if (line.startsWith(outcomePrefix)) attempts.push(JSON.parse(line.slice(outcomePrefix.length)));
  }
  attempts.sort((a, b) => a.iteration - b.iteration);
  const seen = new Set();
  for (const attempt of attempts) {
    if (!Number.isSafeInteger(attempt.iteration) || attempt.iteration < 0 || seen.has(attempt.iteration) ||
        !Number.isSafeInteger(attempt.startedAtMs) || !Number.isSafeInteger(attempt.scenarioStartMs) ||
        !Number.isFinite(attempt.durationMs)) {
      throw new Error(`Invalid or repeated iteration in the k6 ledger: ${attempt.iteration}`);
    }
    seen.add(attempt.iteration);
  }
  return attempts;
}

async function writeJSONL(path, records) {
  const lines = Readable.from((function* () {
    for (const record of records) yield JSON.stringify(record) + '\n';
  })());
  await pipeline(lines, createWriteStream(path));
}

async function droppedDuringMeasurement(path, window) {
  const lines = createInterface({
    input: createReadStream(path).pipe(createGunzip()), crlfDelay: Infinity,
  });
  let dropped = 0;
  for await (const line of lines) {
    if (!line.includes('"metric":"dropped_iterations"')) continue;
    const point = JSON.parse(line);
    if (point.type === 'Point' && insideWindow(Date.parse(point.data.time), window)) {
      dropped += point.data.value;
    }
  }
  return dropped;
}

async function collectPrometheus(baseURL, from, to) {
  const params = new URLSearchParams({
    query: '{job="metricsd",__name__=~"metricsd_.+|process_.+|go_goroutines"}',
    start: String(from / 1000), end: String(to / 1000), step: '5s',
  });
  const response = await request(`${baseURL}/api/v1/query_range?${params}`);
  const series = await response.json();
  if (series.status !== 'success' || !series.data?.result?.length) {
    throw new Error('Prometheus returned no metricsd series in the measurement interval');
  }
  return series;
}

async function main() {
  const config = configuration();
  const root = resolve(process.env.LOAD_RESULTS_DIR || 'results/loadtest');
  const directory = join(root, config.runId);
  await mkdir(root, { recursive: true });
  await mkdir(directory);
  const save = (name, value) => writeFile(join(directory, name), value);
  const saveJSON = (name, value) => save(name, JSON.stringify(value, null, 2) + '\n');
  console.log(`Results: ${directory}`);
  const report = { verdict: 'failed', runId: config.runId };

  try {
    await saveJSON('manifest.json', config);
    await copyFile(join(scriptDirectory, 'workload.mjs'), join(directory, 'workload.mjs'));
    const executable = process.env.K6_BINARY || 'k6';
    const version = spawnSync(executable, ['version'], { encoding: 'utf8' });
    if (version.error || version.status !== 0) throw version.error ?? new Error(version.stderr);
    await save('k6-version.txt', version.stdout);
    await save('metrics-before.prom', await (await request(`${config.baseURL}/metrics`)).text());

    const from = Date.now();
    await runK6(executable, directory, config);
    const to = Date.now();
    report.startedAt = new Date(from).toISOString();
    report.finishedAt = new Date(to).toISOString();
    const metricsErrors = [];
    try {
      await save('metrics-after-load.prom', await (await request(`${config.baseURL}/metrics`)).text());
    } catch (err) {
      metricsErrors.push(err.message);
    }
    if (config.prometheusURL) {
      try {
        await saveJSON('prometheus.json', await collectPrometheus(config.prometheusURL, from, to));
      } catch (err) {
        metricsErrors.push(err.message);
      }
    }
    if (metricsErrors.length) report.metricsErrors = metricsErrors;

    const attempts = await readAttempts(join(directory, 'k6-console.log'));
    await writeJSONL(join(directory, 'attempts.jsonl'), attempts);
    const summary = JSON.parse(await readFile(join(directory, 'k6-summary.json'), 'utf8'));
    const iterations = summary.metrics.iterations?.count ?? 0;
    if (attempts.length !== iterations || attempts.length === 0) {
      throw new Error(`Incomplete k6 ledger: ${attempts.length} records for ${iterations} iterations`);
    }

    const confirmed = [];
    const uncertain = [];
    const startedAt = attempts[0].scenarioStartMs;
    if (attempts.some((attempt) => attempt.scenarioStartMs !== startedAt)) {
      throw new Error('k6 ledger contains different scenario starts');
    }
    const window = measurementWindow(startedAt, config.warmupSeconds, config.durationSeconds);
    const droppedTotal = summary.metrics.dropped_iterations?.count ?? 0;
    const dropped = droppedTotal ? await droppedDuringMeasurement(join(directory, 'k6.json.gz'), window) : 0;
    report.measured = summarizeMeasurement(config, attempts, dropped, window);
    if (report.measured.attemptedBatches === 0) throw new Error('No requests started during the measurement window');
    report.scenario = {
      attemptedBatches: attempts.length, droppedIterations: droppedTotal,
    };
    for (const attempt of attempts) {
      const batch = makeBatch(config, attempt.iteration);
      const body = JSON.stringify(batch);
      if (batch.batch_id !== attempt.batchId || createHash('sha256').update(body).digest('hex') !== attempt.sha256) {
        throw new Error(`Cannot reproduce the exact body of iteration ${attempt.iteration}`);
      }
      if (attempt.result === 'conflict') throw new Error(`Batch ID conflict: ${attempt.batchId}`);
      if (attempt.result === 'applied' || attempt.result === 'duplicate') confirmed.push(attempt.iteration);
      else if (attempt.result === 'unknown') uncertain.push(attempt);
      else if (attempt.result !== 'rejected') throw new Error(`Unexpected k6 result: ${attempt.result}`);
    }
    const reconciled = [];
    const deadline = Date.now() + 120_000;
    for (const attempt of uncertain) {
      if (Date.now() >= deadline) break;
      const body = JSON.stringify(makeBatch(config, attempt.iteration));
      const retries = await recoverBatch(config.baseURL, attempt.batchId, body);
      const result = retries.at(-1).result;
      reconciled.push({ iteration: attempt.iteration, batchId: attempt.batchId, retries, result });
      if (result === 'applied' || result === 'duplicate') confirmed.push(attempt.iteration);
    }
    await writeJSONL(join(directory, 'reconciliation.jsonl'), reconciled);
    report.reconciled = {
      confirmedBatches: reconciled.filter(({ result }) => result === 'applied' || result === 'duplicate').length,
    };
    report.reconciled.unresolvedBatches = uncertain.length - report.reconciled.confirmedBatches;
    if (report.reconciled.unresolvedBatches !== 0) throw new Error('Unresolved batch outcomes; verification would be incomplete');

    const verification = await verifyWindows(config, confirmed, async (url) => (await request(url)).json());
    report.verification = { ...verification, confirmedSamples: confirmed.length * config.batchSize };
    if (verification.mismatchCount !== 0) {
      throw new Error(`Aggregation differs from the reference in ${verification.mismatchCount} series`);
    }
    if (metricsErrors.length) throw new Error('Window verification passed, but metric collection failed');
    report.verdict = 'passed';
    console.log(`Verified ${verification.windowsChecked} windows in ${verification.seriesChecked} series, ${report.verification.confirmedSamples} samples`);
  } catch (err) {
    report.error = err.message;
    console.error(err.message);
    process.exitCode = 1;
  } finally {
    await saveJSON('report.json', report);
  }
}

main().catch((err) => {
  console.error(err.message);
  process.exitCode = 1;
});
