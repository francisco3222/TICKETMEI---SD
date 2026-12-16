import http from 'k6/http';
import { check } from 'k6';


const BASE_URL = __ENV.BASE_URL || 'http://api-gateway:8000';
const EVENTS = ['evt-101', 'evt-102', 'evt-103', 'evt-104'];
const RATE = Number(__ENV.RATE || 4);

export const options = {
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '1m',
      preAllocatedVUs: 10, maxVUs: 30,
    },
  },
  thresholds: {
    'http_req_duration{name:create_order}': ['p(95)<500'],
    checks: ['rate>0.99'],
  },
};

export default function () {
  const payload = JSON.stringify({
    customer_id: `cust-${__VU}`,
    event_id: EVENTS[Math.floor(Math.random() * EVENTS.length)],
    quantity: Math.floor(Math.random() * 4) + 1,   // 1..4 (limite por compra)
    email: `cliente${__VU}@ticketmei.pt`,
  });

  const res = http.post(`${BASE_URL}/orders`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'create_order' },
  });

  const ok = check(res, {
    'status is 201': (r) => r.status === 201,
    'order is CONFIRMED': (r) => r.status === 201 && r.json('status') === 'CONFIRMED',
  });

  if (ok) {
    const get = http.get(`${BASE_URL}/orders/${res.json('id')}`, { tags: { name: 'get_order' } });
    check(get, { 'GET /orders/{id} is 200': (r) => r.status === 200 });
  }
}
