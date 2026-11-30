// Soak profile: 2x normal traffic for 8 h. Looks for leaks, slow drift in
// hold expiry/sweeper lag, connection-pool creep, Kafka lag that never
// returns to zero. Run weekly in staging and before each tier-1 drop.
import { browse, buyer } from './lib.js';

const S = Number(__ENV.SCALE || 0.05);
const r = (x) => Math.max(1, Math.round(x * S));

export const options = {
  scenarios: {
    browse: { executor: 'constant-arrival-rate', exec: 'doBrowse', rate: r(3920), timeUnit: '1s',
              duration: __ENV.DURATION || '8h', preAllocatedVUs: r(4000), maxVUs: r(20000) },
    buyers: { executor: 'constant-arrival-rate', exec: 'doBuy', rate: r(80), timeUnit: '1s',
              duration: __ENV.DURATION || '8h', preAllocatedVUs: r(2000), maxVUs: r(10000) },
  },
  thresholds: {
    'http_req_duration{name:hold}': ['p(99)<300'],
    'http_req_failed': ['rate<0.001'],
  },
};

export function doBrowse() { browse(); }
export function doBuy() { buyer(0.6); }
