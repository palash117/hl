// Shared journey for the k6 profiles. Same API as prototype/cmd/server, so
// every profile can run against the prototype (small SCALE) or staging.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

export const BASE = __ENV.BASE_URL || 'http://127.0.0.1:8080';
export const holdLatency = new Trend('hold_latency', true);
export const holdOK = new Rate('hold_success');
export const shed = new Counter('shed_responses');
export const soldOut = new Counter('sold_out_responses');

const json = { headers: { 'Content-Type': 'application/json' } };

function jitter(n, baseS, maxS) {           // full-jitter backoff, seconds
  return Math.random() * Math.min(maxS, baseS * 2 ** n);
}

// Browse traffic: the 50 in "50:1". Served by CDN in production.
export function browse() {
  const r = http.get(`${BASE}/v1/availability`, { tags: { name: 'availability' } });
  check(r, { 'availability 200': (x) => x.status === 200 });
}

// Write path: join -> wait -> hold -> (pay). The 1 in "50:1".
export function buyer(payRate = 0.6) {
  const user = `k6-${__VU}-${__ITER}-${Math.floor(Math.random() * 1e9)}`;
  const dev = `dev-${user}`;
  const hdr = (tok) => ({ headers: { 'Content-Type': 'application/json', 'X-Device-Id': dev,
                                     Authorization: tok ? `Bearer ${tok}` : '' } });

  http.post(`${BASE}/v1/queue/join`, JSON.stringify({ user, device: dev }), { ...json, tags: { name: 'join' } });
  let token = '';
  for (let n = 0; !token && n < 60; n++) {
    const s = http.get(`${BASE}/v1/queue/status?user=${user}`, { tags: { name: 'queue_status' } });
    token = s.status === 200 ? (s.json('token') || '') : '';
    if (!token) sleep(jitter(n, 0.2, 2));
  }
  if (!token) return;

  const tier = ['A', 'A', 'A', 'A', 'B', 'B', 'C', 'D'][Math.floor(Math.random() * 8)];
  const res = http.post(`${BASE}/v1/holds`, JSON.stringify({ tier, qty: 1 + Math.floor(Math.random() * 4) }),
                        { ...hdr(token), tags: { name: 'hold' } });
  holdLatency.add(res.timings.duration);
  holdOK.add(res.status === 201);
  if (res.status === 503 || res.status === 429) shed.add(1);
  if (res.status === 409) soldOut.add(1);
  check(res, { 'hold answered (201/409/429/503)': (r) => [201, 409, 429, 503].includes(r.status) });
  if (res.status !== 201 || Math.random() >= payRate) return;

  const id = res.json('order_id');
  http.post(`${BASE}/v1/orders/${id}/pay`, JSON.stringify({ card_token: 'tok_test_visa' }),
            { ...hdr(token), tags: { name: 'pay' } });
  for (let n = 0; n < 20; n++) {
    sleep(jitter(Math.min(n, 3), 0.25, 2));
    const o = http.get(`${BASE}/v1/orders/${id}`, { ...hdr(token), tags: { name: 'order_status' } });
    if (o.status === 200 && o.json('status') !== 'PAYMENT_PENDING') return;
  }
}
