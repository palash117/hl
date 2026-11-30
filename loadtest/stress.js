// Stress profile: step the write path up until it breaks, to find the knee
// and to prove graceful degradation: past capacity we must see fast 429/503
// (shedding), not rising latency and timeouts. Pass = p99 of *answered*
// hold requests stays < 500 ms at every step, and no step returns 5xx other
// than 503 with Retry-After.
import { buyer } from './lib.js';

const S = Number(__ENV.SCALE || 0.01);
const r = (x) => Math.max(1, Math.round(x * S));

export const options = {
  scenarios: {
    buyers: {
      executor: 'ramping-arrival-rate', exec: 'doBuy', timeUnit: '1s',
      startRate: r(5000), preAllocatedVUs: r(20000), maxVUs: r(400000),
      stages: [10000, 20000, 30000, 40000, 60000, 80000].flatMap((t) => [
        { duration: '30s', target: r(t) }, { duration: '2m', target: r(t) },
      ]),
    },
  },
  thresholds: {
    'http_req_duration{name:hold}': ['p(99)<500'],
    'checks': ['rate>0.999'],
  },
};

export function doBuy() { buyer(0.6); }
