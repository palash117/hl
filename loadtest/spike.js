// Spike profile: 2K rps -> 500K rps in 30 s, hold 10 min, drop off.
// Full scale needs distributed k6 (k6-operator, parallelism ~250 runners).
// Against the prototype use SCALE=0.01 (5K rps peak).
//   k6 run -e BASE_URL=https://staging.example.invalid -e SCALE=1 spike.js
import { browse, buyer } from './lib.js';

const S = Number(__ENV.SCALE || 0.01);
const r = (x) => Math.max(1, Math.round(x * S));

export const options = {
  discardResponseBodies: false,
  scenarios: {
    browse: {   // 50 parts
      executor: 'ramping-arrival-rate', exec: 'doBrowse', timeUnit: '1s',
      startRate: r(1960), preAllocatedVUs: r(20000), maxVUs: r(200000),
      stages: [
        { duration: '2m', target: r(1960) },     // baseline
        { duration: '30s', target: r(490000) },  // the drop opens
        { duration: '10m', target: r(490000) },  // sustained peak
        { duration: '1m', target: r(1960) },     // falls off sharply
      ],
    },
    buyers: {   // 1 part
      executor: 'ramping-arrival-rate', exec: 'doBuy', timeUnit: '1s',
      startRate: r(40), preAllocatedVUs: r(20000), maxVUs: r(200000),
      stages: [
        { duration: '2m', target: r(40) },
        { duration: '30s', target: r(10000) },
        { duration: '10m', target: r(10000) },
        { duration: '1m', target: r(40) },
      ],
    },
  },
  thresholds: {
    'http_req_duration{name:hold}': ['p(99)<500'],      // the SLO
    'http_req_duration{name:availability}': ['p(99)<200'],
    hold_success: ['rate>0.0'],                         // informative; sold-out is a valid answer
    'checks': ['rate>0.999'],                           // no 5xx other than deliberate 503 shedding
  },
};

export function doBrowse() { browse(); }
export function doBuy() { buyer(0.6); }
