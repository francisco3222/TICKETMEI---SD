"""Saga ORQUESTRADA do checkout (Parte II, fase 2, RNF6).

O Order é o ORQUESTRADOR: é ele que diz, passo a passo, o que cada serviço faz e que desfaz
o que já foi feito se algum passo falhar (não há transações distribuídas / 2PC).

    Passo 1  Inventory  POST /inventory/reserve   reserva os bilhetes          (compensação: /inventory/release)
    Passo 2  Payment    POST /payments            cobra o cliente               (compensação: /payments/refund)
    Passo 3  Order      CONFIRMED + OrderCreated  confirma a compra (sem compensação: é o último passo)

    reserva falha (esgotado)      -> ABORTA. Nada foi feito, nada a compensar.
    pagamento falha / circuito OPEN -> COMPENSA: liberta os bilhetes (e cancela/reembolsa a cobrança, se o
                                      Payment chegou a ser chamado) -> ABORTA.

Este ficheiro só tem a lógica da Saga. As chamadas HTTP e os dados estão em app.py e entram como funções
(`SagaSteps`), o que permite testar a Saga sem rede (test_saga.py).

Métricas Prometheus (nomes do enunciado + extras):
  saga_transactions_initiated_total   sagas iniciadas
  saga_transactions_success_total     sagas concluídas com sucesso (compra CONFIRMED)
  saga_transactions_aborted_total     sagas abortadas, por motivo (reason)
  saga_compensations_executed_total   compensações executadas, por ação e resultado (success|failed)
  saga_duration_seconds               duração da saga por desfecho (success|compensated|rejected|compensation_failed)
  saga_step_duration_seconds          duração de cada passo (reserve, payment, confirm, compensate)
  saga_compensations_pending          compensações que falharam e estão à espera de nova tentativa
"""

import logging
import random
import threading
import time
from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

from circuit_breaker import CallFailed, CircuitOpenError

log = logging.getLogger("order.saga")

# ---------------------------------------------------------------- métricas
saga_initiated = Counter("saga_transactions_initiated", "Fluxos de checkout (sagas) iniciados.")
saga_success = Counter("saga_transactions_success", "Sagas concluídas com sucesso (compra CONFIRMED).")
saga_aborted = Counter(
    "saga_transactions_aborted",
    "Sagas abortadas. reason: out_of_stock, inventory_unavailable, circuit_open, payment_failed, payment_rejected.",
    ("reason",),
)
saga_compensations = Counter(
    "saga_compensations_executed",
    "Ações de compensação executadas. action: release_inventory | refund_payment; outcome: success | failed.",
    ("action", "outcome"),
)
saga_duration = Histogram(
    "saga_duration_seconds",
    "Duração total da saga. outcome: success | compensated (abortada depois de compensar) | "
    "rejected (esgotado, nada a compensar) | compensation_failed.",
    ("outcome",),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 30),
)
saga_step_duration = Histogram(
    "saga_step_duration_seconds",
    "Duração de cada passo da saga.",
    ("step",),
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10),
)
saga_compensations_pending = Gauge(
    "saga_compensations_pending", "Compensações falhadas à espera de nova tentativa em segundo plano.",
)


def init_metrics():
    """Cria as séries a 0 no arranque (os gráficos não ficam vazios)."""
    for reason in ("out_of_stock", "inventory_unavailable", "circuit_open", "payment_failed", "payment_rejected"):
        saga_aborted.labels(reason)
    for action in ("release_inventory", "refund_payment"):
        for outcome in ("success", "failed"):
            saga_compensations.labels(action, outcome)
    for outcome in ("success", "compensated", "rejected", "compensation_failed"):
        saga_duration.labels(outcome)
    saga_compensations_pending.set(0)


# ---------------------------------------------------------------- erros que os passos podem lançar
class StockUnavailable(Exception):
    """Inventory respondeu 409: não há bilhetes suficientes."""

    def __init__(self, available=None):
        super().__init__("not enough tickets available")
        self.available = available


class InventoryUnavailable(Exception):
    """Inventory não respondeu (timeout/ligação/5xx): não se sabe se a reserva chegou a ser feita."""


class PaymentRejected(Exception):
    """Payment respondeu 4xx: erro do pedido, não do Payment -> não conta para o circuito."""


class SagaResult:
    """Desfecho de uma saga: o que o Order deve responder ao cliente."""

    def __init__(self, ok, http_status, body, outcome, reason=None, compensation=None):
        self.ok = ok
        self.http_status = http_status
        self.body = body                # corpo da resposta de erro (None em caso de sucesso)
        self.outcome = outcome          # success | compensated | rejected | compensation_failed
        self.reason = reason
        self.compensation = compensation  # None | "NOT_NEEDED" | "DONE" | "PENDING"


class SagaSteps:
    """Ligações da Saga ao resto do Order. Cada atributo é uma função que recebe a `order`."""

    def __init__(self, reserve, charge, release, refund, payment_attempted, confirm, on_step, on_fallback=None):
        self.reserve = reserve                        # lança StockUnavailable | InventoryUnavailable
        self.charge = charge                          # lança CircuitOpenError | CallFailed | PaymentRejected
        self.release = release                        # compensação do passo 1 (lança em caso de erro)
        self.refund = refund                          # compensação do passo 2 (lança em caso de erro)
        self.payment_attempted = payment_attempted    # True se algum pedido chegou a sair para o Payment
        self.confirm = confirm                        # passo 3: CONFIRMED + OrderCreated; devolve a compra
        self.on_step = on_step                        # on_step(order, step, status, detail=None): regista no histórico
        self.on_fallback = on_fallback                # chamado quando o circuito está OPEN


class CheckoutSaga:
    COMPENSATION_ATTEMPTS = 3
    PENDING_MAX_TRIES = 60

    def __init__(self, steps, sleep=time.sleep):
        self.steps = steps
        self._sleep = sleep
        self._pending = []                       # [(order, action, tries)]
        self._pending_lock = threading.Lock()

    # ------------------------------------------------------------ execução
    def run(self, order):
        saga_initiated.inc()
        started = perf_counter()
        try:
            result = self._execute(order)
        except Exception as error:  # noqa: BLE001  (bug inesperado: compensa tudo e aborta)
            log.exception("Saga of order %s crashed", order["id"])
            result = self._abort(order, "payment_failed", 500, {"error": "Internal error", "detail": str(error)},
                                 ("release_inventory", "refund_payment"))
        saga_duration.labels(result.outcome).observe(perf_counter() - started)
        return result

    def _execute(self, order):
        s = self.steps

        # ---- Passo 1: reservar os bilhetes no Inventory
        s.on_step(order, "reserve_inventory", "STARTED")
        t = perf_counter()
        try:
            s.reserve(order)
        except StockUnavailable as error:
            saga_step_duration.labels("reserve").observe(perf_counter() - t)
            s.on_step(order, "reserve_inventory", "REJECTED", "out of stock")
            # Nada foi reservado -> nada a compensar.
            return self._abort(order, "out_of_stock", 409,
                               {"error": "Not enough tickets available", "available_tickets": error.available}, ())
        except InventoryUnavailable:
            saga_step_duration.labels("reserve").observe(perf_counter() - t)
            s.on_step(order, "reserve_inventory", "UNKNOWN", "inventory did not answer")
            # A reserva pode ter sido feita sem a resposta nos chegar: liberta por segurança (idempotente).
            return self._abort(order, "inventory_unavailable", 503,
                               {"error": "Inventory service unavailable, try again later"}, ("release_inventory",))
        saga_step_duration.labels("reserve").observe(perf_counter() - t)
        s.on_step(order, "reserve_inventory", "OK")

        # ---- Passo 2: cobrar no Payment (circuit breaker + retry com jitter vivem dentro de charge)
        s.on_step(order, "charge_payment", "STARTED")
        t = perf_counter()
        try:
            payment = s.charge(order)
        except CircuitOpenError:
            saga_step_duration.labels("payment").observe(perf_counter() - t)
            s.on_step(order, "charge_payment", "FAILED", "circuit open")
            if s.on_fallback:
                s.on_fallback()
            return self._abort(order, "circuit_open", 503, {"error": "Payment system unavailable, try again later"},
                               self._payment_compensations(order))
        except CallFailed as error:
            saga_step_duration.labels("payment").observe(perf_counter() - t)
            s.on_step(order, "charge_payment", "FAILED", error.reason)
            return self._abort(order, "payment_failed", 502, {"error": "Payment failed", "detail": error.reason},
                               self._payment_compensations(order))
        except PaymentRejected as error:
            saga_step_duration.labels("payment").observe(perf_counter() - t)
            s.on_step(order, "charge_payment", "REJECTED", str(error))
            return self._abort(order, "payment_rejected", 422, {"error": "Payment rejected", "detail": str(error)},
                               self._payment_compensations(order))
        saga_step_duration.labels("payment").observe(perf_counter() - t)
        s.on_step(order, "charge_payment", "OK")

        # ---- Passo 3: confirmar a compra (e publicar OrderCreated)
        t = perf_counter()
        confirmed = s.confirm(order, payment)
        saga_step_duration.labels("confirm").observe(perf_counter() - t)
        s.on_step(order, "confirm_order", "OK")
        saga_success.inc()
        return SagaResult(True, 201, confirmed, "success")

    def _payment_compensations(self, order):
        """Liberta sempre os bilhetes; só cancela/reembolsa se o Payment chegou a ser chamado."""
        if self.steps.payment_attempted(order):
            return ("release_inventory", "refund_payment")
        return ("release_inventory",)

    # ------------------------------------------------------------ compensação
    def _abort(self, order, reason, http_status, body, actions):
        saga_aborted.labels(reason).inc()
        if not actions:
            return SagaResult(False, http_status, body, "rejected", reason, "NOT_NEEDED")
        t = perf_counter()
        all_ok = all([self._compensate(order, action) for action in actions])   # tenta todas, mesmo que uma falhe
        saga_step_duration.labels("compensate").observe(perf_counter() - t)
        if all_ok:
            return SagaResult(False, http_status, body, "compensated", reason, "DONE")
        return SagaResult(False, http_status, body, "compensation_failed", reason, "PENDING")

    def _compensate(self, order, action):
        fn = self.steps.release if action == "release_inventory" else self.steps.refund
        for attempt in range(self.COMPENSATION_ATTEMPTS):
            try:
                fn(order)
                saga_compensations.labels(action, "success").inc()
                self.steps.on_step(order, action, "OK")
                return True
            except Exception as error:  # noqa: BLE001
                log.warning("Compensation %s of order %s failed (attempt %s): %s", action, order["id"], attempt + 1, error)
                if attempt + 1 < self.COMPENSATION_ATTEMPTS:
                    self._sleep(random.uniform(0, 0.1 * 2 ** attempt))
        saga_compensations.labels(action, "failed").inc()
        self.steps.on_step(order, action, "FAILED", "will retry in background")
        with self._pending_lock:
            self._pending.append([order, action, 0])
            saga_compensations_pending.set(len(self._pending))
        return False

    def retry_pending(self):
        """Repete (uma vez cada) as compensações que falharam. Chamado em ciclo por pending_loop()."""
        with self._pending_lock:
            batch, self._pending = self._pending, []
        still_pending = []
        for item in batch:
            order, action, tries = item
            fn = self.steps.release if action == "release_inventory" else self.steps.refund
            try:
                fn(order)
                saga_compensations.labels(action, "success").inc()
                self.steps.on_step(order, action, "OK", "after background retry")
                log.info("Pending compensation %s of order %s done", action, order["id"])
            except Exception:  # noqa: BLE001
                item[2] = tries + 1
                if item[2] < self.PENDING_MAX_TRIES:
                    still_pending.append(item)
                else:
                    log.error("Giving up compensation %s of order %s", action, order["id"])
        with self._pending_lock:
            self._pending.extend(still_pending)
            saga_compensations_pending.set(len(self._pending))

    def pending_loop(self, interval=5.0):
        while True:
            self._sleep(interval)
            self.retry_pending()

    def pending_count(self):
        with self._pending_lock:
            return len(self._pending)
