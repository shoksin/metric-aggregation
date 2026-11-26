import http from 'k6/http';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    endpoint: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.COMPARE_RATE),
      timeUnit: '1s',
      duration: __ENV.COMPARE_DURATION + 's',
      preAllocatedVUs: 20,
      maxVUs: 100,
      gracefulStop: '6s',
    },
  },
};

export default function () {
  http.get(__ENV.COMPARE_TARGET, { redirects: 0, timeout: '5s' });
}
