import { sha256 } from 'k6/crypto';
import exec from 'k6/execution';
import http from 'k6/http';

import { classifyResponse, makeBatch } from './workload.mjs';

const config = JSON.parse(__ENV.METRICSD_WORKLOAD);

export const options = {
  scenarios: {
    ingestion: {
      executor: 'constant-arrival-rate',
      rate: config.rate,
      timeUnit: '1s',
      duration: `${config.durationSeconds}s`,
      preAllocatedVUs: config.preAllocatedVUs,
      maxVUs: config.maxVUs,
      gracefulStop: '20s',
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const iteration = exec.scenario.iterationInTest;
  const batch = makeBatch(config, iteration);
  const body = JSON.stringify(batch);
  const response = http.post(`${config.baseURL}/v1/batches`, body, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: '/v1/batches' },
    timeout: '17s',
    redirects: 0,
  });
  let data;
  if (response.status === 200) {
    try {
      data = response.json();
    } catch {
      // An invalid success response leaves the database outcome unknown.
    }
  }
  console.log('attempt ' + JSON.stringify({
    iteration,
    batchId: batch.batch_id,
    sha256: sha256(body, 'hex'),
    status: response.status,
    result: classifyResponse(batch.batch_id, response.status, data),
    errorCode: response.error_code || null,
  }));
}
