import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

// Parte II – Fase 2: teste da Saga de checkout (Inventory -> Payment -> Order).
//
// O que faz
//   1. (setup)   configura um evento com apenas 20 bilhetes no Inventory e, opcionalmente, injeta falhas no Payment;
//   2. (teste)   1000 VUs compram 1 bilhete cada, TODOS NO MESMO INSTANTE (shared-iterations, 1000 VUs a arrancar juntos);
//   3. (teardown) valida a consistência entre as bases de dados do Inventory, do Payment e do Order e compara a
//                 latência das sagas bem-sucedidas com as compensadas.
//
// Resultado esperado: EXATAMENTE 20 compras CONFIRMED, nunca mais (sem overbooking).
//   - Sem falhas no Payment (por defeito): as 980 restantes são recusadas no passo 1 (409, esgotado). Nada foi reservado,
//     por isso não há nada a compensar.
//   - Com PAYMENT_ERROR_RATE=1 (o Payment falha 100 % durante FAULT_SECONDS=8 s e depois recupera): os pagamentos falham
//     DEPOIS de reservar -> a Saga executa as compensações (liberta o bilhete e cancela a cobrança) e o circuit breaker
//     abre. Quem teve o pagamento recusado tenta de novo (como um cliente faria) até o Payment recuperar, por isso no fim
//     continuam a ser exatamente 20 compras, sem bilhetes presos nem clientes cobrados sem bilhete.
//
// Vai DIRETAMENTE ao Order/Inventory/Payment (não ao gateway): todos os pedidos do k6 saem do mesmo IP e o rate limiter
// do gateway (5/s por IP) rejeitaria quase tudo com 429.
//
//   docker compose:  docker compose --profile testing run --rm k6 run saga-test.js
//                    docker compose --profile testing run --rm -e PAYMENT_ERROR_RATE=1 k6 run saga-test.js
//   Kubernetes:      bash scripts/run-saga-test-k8s.sh            (corre como Job dentro do cluster; ver README)

const ORDER_URL = __ENV.ORDER_URL || 'http://order:8002';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const PAYMENT_URL = __ENV.PAYMENT_URL || 'http://payment:8004';
const EVENT_ID = __ENV.EVENT_ID || 'evt-104';                       // tem de existir no Catalog
const TICKETS = Number(__ENV.TICKETS || 20);
const BUYERS = Number(__ENV.BUYERS || 1000);
const PAYMENT_ERROR_RATE = Number(__ENV.PAYMENT_ERROR_RATE || 0);
const FAULT_SECONDS = Number(__ENV.FAULT_SECONDS || 8);             // duração da degradação do Payment (só se PAYMENT_ERROR_RATE > 0)
const MAX_RETRY_SECONDS = Number(__ENV.MAX_RETRY_SECONDS || 60);     // quanto tempo um cliente insiste se o pagamento falhar
const JSON_HEADERS = { 'Content-Type': 'application/json' };

// Contagens (o que aconteceu a cada tentativa de compra)
const confirmed = new Counter('orders_201_confirmed');               // saga concluída
const soldOut = new Counter('orders_409_sold_out');                  // abortada no passo 1 (sem compensação)
const compensated = new Counter('orders_5xx_payment_compensated');   // abortada no passo 2 (com compensação)
const unexpected = new Counter('unexpected_responses');              // qualquer outra resposta = bug
const violations = new Counter('consistency_violations');            // falhas na validação final

// Latência por tipo de saga (comparar bem-sucedidas vs compensadas vs recusadas)
const latSuccess = new Trend('saga_latency_success', true);
const latCompensated = new Trend('saga_latency_compensated', true);
const latSoldOut = new Trend('saga_latency_sold_out', true);

const scenarios = {
  burst: {
    executor: 'shared-iterations', vus: BUYERS, iterations: BUYERS, maxDuration: `${MAX_RETRY_SECONDS + 60}s`,
  },
};
if (PAYMENT_ERROR_RATE > 0) {
  // O Payment recupera passados FAULT_SECONDS: o circuit breaker volta a CLOSED e as sagas pendentes concluem
  scenarios.restore_payment = {
    executor: 'per-vu-iterations', vus: 1, iterations: 1, startTime: `${FAULT_SECONDS}s`, exec: 'restorePayment',
  };
}

export const options = {
  scenarios,
  thresholds: {
    orders_201_confirmed: [`count==${TICKETS}`],                      // nem 19, nem 21
    unexpected_responses: ['count==0'],
    consistency_violations: ['count==0'],
  },
  teardownTimeout: '120s',
};

const get = (url) => http.get(url, { tags: { name: 'validation' } });

export function setup() {
  const run = `saga${Date.now().toString(36)}`;
  const stock = http.post(`${INVENTORY_URL}/inventory/stock`,
    JSON.stringify({ event_id: EVENT_ID, total_tickets: TICKETS, reset: true }), { headers: JSON_HEADERS });
  if (stock.status !== 200) throw new Error(`Não consegui configurar o stock: HTTP ${stock.status} ${stock.body}`);
  const faults = http.post(`${PAYMENT_URL}/payments/configure-faults`,
    JSON.stringify({ error_rate: PAYMENT_ERROR_RATE, latency_ms: 0 }), { headers: JSON_HEADERS });
  if (faults.status !== 200) throw new Error(`Não consegui configurar o Payment: HTTP ${faults.status} ${faults.body}`);
  console.log(`[setup] ${EVENT_ID}: ${TICKETS} bilhetes; ${BUYERS} compradores; erros no Payment = ${PAYMENT_ERROR_RATE * 100}%${PAYMENT_ERROR_RATE > 0 ? ` durante ${FAULT_SECONDS}s` : ''}; run=${run}`);
  return { run };
}

export default function (data) {
  const deadline = Date.now() + MAX_RETRY_SECONDS * 1000;
  const payload = JSON.stringify({
    customer_id: `${data.run}-${__VU}`, event_id: EVENT_ID, quantity: 1, email: `vu${__VU}@ticketmei.pt`,
  });
  for (;;) {
    const res = http.post(`${ORDER_URL}/orders`, payload, {
      headers: JSON_HEADERS, timeout: '60s', tags: { name: 'POST /orders' },
      responseCallback: http.expectedStatuses(201, 409, 502, 503),
    });
    const ms = res.timings.duration;
    if (res.status === 201) { confirmed.add(1); latSuccess.add(ms); return; }
    if (res.status === 409) { soldOut.add(1); latSoldOut.add(ms); return; }   // esgotado: desiste
    if (res.status === 502 || res.status === 503) {
      compensated.add(1); latCompensated.add(ms);
      if (Date.now() > deadline) return;
      sleep(1 + 2 * Math.random());                                 // cliente tenta de novo daqui a 1-3 s
      continue;
    }
    unexpected.add(1);
    console.error(`Resposta inesperada ${res.status}: ${String(res.body).slice(0, 200)}`);
    return;
  }
}

export function restorePayment() {
  const res = http.post(`${PAYMENT_URL}/payments/configure-faults`, JSON.stringify({ error_rate: 0, latency_ms: 0 }), { headers: JSON_HEADERS });
  console.log(`[${new Date().toISOString()}] Payment recuperou (HTTP ${res.status})`);
}

function fail(message) {
  violations.add(1);
  console.error(`  ✗ ${message}`);
}

function expect(condition, okMessage, failMessage) {
  if (condition) console.log(`  ✓ ${okMessage}`); else fail(failMessage);
}

export function teardown(data) {
  // Repor o Payment antes de tudo (mesmo que a validação falhe)
  http.post(`${PAYMENT_URL}/payments/configure-faults`, JSON.stringify({ error_rate: 0, latency_ms: 0 }), { headers: JSON_HEADERS });

  console.log('\n=== Validação de consistência Inventory / Payment / Order ===');
  const inv = get(`${INVENTORY_URL}/inventory/${EVENT_ID}`).json();
  const orders = get(`${ORDER_URL}/orders?customer_id_prefix=${data.run}-&event_id=${EVENT_ID}`).json();
  const payments = get(`${PAYMENT_URL}/payments`).json();

  const ok = orders.filter((o) => o.status === 'CONFIRMED');
  const failed = orders.filter((o) => o.status === 'FAILED');
  const stuck = orders.filter((o) => o.status !== 'CONFIRMED' && o.status !== 'FAILED');
  const soldTickets = ok.reduce((sum, o) => sum + o.quantity, 0);
  const orderIds = new Set(orders.map((o) => o.id));
  const paymentsByOrder = {};
  payments.filter((p) => orderIds.has(p.order_id)).forEach((p) => { (paymentsByOrder[p.order_id] = paymentsByOrder[p.order_id] || []).push(p); });
  const allPayments = Object.values(paymentsByOrder).reduce((acc, list) => acc.concat(list), []);
  const successPayments = allPayments.filter((p) => p.status === 'SUCCESS');
  const refunded = allPayments.filter((p) => p.status === 'REFUNDED');

  console.log(`Order:     ${orders.length} compras deste teste -> ${ok.length} CONFIRMED, ${failed.length} FAILED, ${stuck.length} noutro estado`);
  console.log(`Inventory: total=${inv.total_tickets} disponíveis=${inv.available_tickets} reservados=${inv.reserved_tickets} `
    + `(reservas ativas=${inv.active_reservations}, libertadas=${inv.released_reservations})`);
  console.log(`Payment:   ${allPayments.length} cobranças destas compras -> ${successPayments.length} SUCCESS, ${refunded.length} REFUNDED, `
    + `${allPayments.length - successPayments.length - refunded.length} FAILED`);

  expect(ok.length === TICKETS, `exatamente ${TICKETS} compras CONFIRMED`, `esperava ${TICKETS} CONFIRMED e há ${ok.length}`);
  expect(inv.available_tickets === inv.total_tickets - soldTickets,
    `Inventory: disponíveis (${inv.available_tickets}) = total (${inv.total_tickets}) - vendidos (${soldTickets})`,
    `Inventory incoerente: disponíveis=${inv.available_tickets}, total=${inv.total_tickets}, vendidos=${soldTickets}`);
  expect(inv.available_tickets >= 0, 'sem overbooking (stock nunca negativo)', `stock negativo: ${inv.available_tickets}`);
  expect(inv.active_reservations === ok.length, 'reservas ativas no Inventory = compras CONFIRMED',
    `reservas ativas (${inv.active_reservations}) != CONFIRMED (${ok.length})`);
  expect(ok.every((o) => (paymentsByOrder[o.id] || []).filter((p) => p.status === 'SUCCESS').length === 1
      && (paymentsByOrder[o.id] || []).find((p) => p.status === 'SUCCESS').amount === o.total_amount),
    'cada compra CONFIRMED tem exatamente 1 pagamento SUCCESS com o valor certo',
    'há compras CONFIRMED sem pagamento SUCCESS único ou com valor errado');
  expect(successPayments.length === ok.length, 'nenhum cliente cobrado sem bilhete (pagamentos SUCCESS = CONFIRMED)',
    `pagamentos SUCCESS (${successPayments.length}) != CONFIRMED (${ok.length}): há clientes cobrados sem bilhete`);
  expect(stuck.length === 0, 'nenhuma compra ficou a meio da saga', `${stuck.length} compras presas em PENDING/STOCK_RESERVED`);
  expect(failed.every((o) => o.compensation === 'DONE' || o.compensation === 'NOT_NEEDED'),
    'todas as compras FAILED ficaram compensadas (ou nada havia a compensar)',
    `${failed.filter((o) => o.compensation === 'PENDING').length} compensações por concluir`);
  const byReason = {};
  failed.forEach((o) => { byReason[o.failure_reason] = (byReason[o.failure_reason] || 0) + 1; });
  console.log(`Compras FAILED por motivo: ${JSON.stringify(byReason)}`);
  const compensatedOrders = failed.filter((o) => o.compensation === 'DONE').length;
  console.log(`Sagas com compensação executada (bilhete libertado${PAYMENT_ERROR_RATE > 0 ? ' e cobrança cancelada' : ''}): ${compensatedOrders}`);
  console.log('Latência das sagas: ver saga_latency_success / saga_latency_compensated / saga_latency_sold_out no resumo abaixo.\n');
}
