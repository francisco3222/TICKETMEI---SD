"""Testes da Saga de checkout, sem rede (correm no CI: cd order && python -m unittest -v test_saga)."""

import unittest

from circuit_breaker import CallFailed, CircuitOpenError
from saga import CheckoutSaga, InventoryUnavailable, PaymentRejected, SagaSteps, StockUnavailable


class Harness:
    """Regista a ordem das chamadas e deixa escolher o que cada passo faz."""

    def __init__(self, reserve=None, charge=None, release=None, refund=None, attempted=True):
        self.calls = []
        self.steps_log = []
        self.fallbacks = 0
        self._reserve, self._charge, self._release, self._refund = reserve, charge, release, refund
        self.attempted = attempted

    def reserve(self, order):
        self.calls.append("reserve")
        if self._reserve:
            raise self._reserve

    def charge(self, order):
        self.calls.append("charge")
        if self._charge:
            raise self._charge
        return {"id": "pay-1"}

    def release(self, order):
        self.calls.append("release")
        if callable(self._release):
            self._release()

    def refund(self, order):
        self.calls.append("refund")
        if callable(self._refund):
            self._refund()

    def confirm(self, order, payment):
        self.calls.append("confirm")
        return dict(order, status="CONFIRMED", payment_id=payment["id"])

    def saga(self):
        return CheckoutSaga(SagaSteps(
            reserve=self.reserve, charge=self.charge, release=self.release, refund=self.refund,
            payment_attempted=lambda order: self.attempted, confirm=self.confirm,
            on_step=lambda order, step, status, detail=None: self.steps_log.append((step, status)),
            on_fallback=lambda: setattr(self, "fallbacks", self.fallbacks + 1),
        ), sleep=lambda s: None)


ORDER = {"id": "o-1", "event_id": "evt-1", "quantity": 1}


class CheckoutSagaTest(unittest.TestCase):
    def test_success_runs_three_steps_in_order(self):
        h = Harness()
        result = h.saga().run(dict(ORDER))
        self.assertTrue(result.ok)
        self.assertEqual(result.http_status, 201)
        self.assertEqual(result.outcome, "success")
        self.assertEqual(h.calls, ["reserve", "charge", "confirm"])     # sem compensações

    def test_out_of_stock_aborts_without_charging_or_compensating(self):
        h = Harness(reserve=StockUnavailable(0))
        result = h.saga().run(dict(ORDER))
        self.assertEqual((result.ok, result.http_status, result.outcome, result.reason),
                         (False, 409, "rejected", "out_of_stock"))
        self.assertEqual(result.compensation, "NOT_NEEDED")
        self.assertEqual(h.calls, ["reserve"])                          # nunca chama o Payment

    def test_payment_failure_releases_tickets_and_refunds(self):
        h = Harness(charge=CallFailed("HTTP 500", "500"))
        result = h.saga().run(dict(ORDER))
        self.assertEqual((result.http_status, result.outcome, result.reason), (502, "compensated", "payment_failed"))
        self.assertEqual(result.compensation, "DONE")
        self.assertEqual(h.calls, ["reserve", "charge", "release", "refund"])

    def test_circuit_open_releases_tickets_without_refund_when_payment_never_called(self):
        h = Harness(charge=CircuitOpenError(), attempted=False)
        result = h.saga().run(dict(ORDER))
        self.assertEqual((result.http_status, result.reason), (503, "circuit_open"))
        self.assertEqual(result.body, {"error": "Payment system unavailable, try again later"})
        self.assertEqual(h.calls, ["reserve", "charge", "release"])     # sem refund: o Payment não foi chamado
        self.assertEqual(h.fallbacks, 1)

    def test_payment_rejected_is_422_and_compensated(self):
        h = Harness(charge=PaymentRejected("HTTP 400"))
        result = h.saga().run(dict(ORDER))
        self.assertEqual((result.http_status, result.outcome), (422, "compensated"))
        self.assertIn("release", h.calls)

    def test_inventory_down_releases_just_in_case(self):
        h = Harness(reserve=InventoryUnavailable("timeout"))
        result = h.saga().run(dict(ORDER))
        self.assertEqual((result.http_status, result.reason), (503, "inventory_unavailable"))
        self.assertEqual(h.calls, ["reserve", "release"])               # a reserva pode ter chegado ao Inventory

    def test_failed_compensation_is_retried_in_background(self):
        state = {"fail": True}

        def flaky_release():
            if state["fail"]:
                raise ConnectionError("inventory down")

        h = Harness(charge=CallFailed("HTTP 500", "500"), release=flaky_release)
        saga = h.saga()
        result = saga.run(dict(ORDER))
        self.assertEqual((result.outcome, result.compensation), ("compensation_failed", "PENDING"))
        self.assertEqual(saga.pending_count(), 1)
        self.assertIn("refund", h.calls)                                # a outra compensação foi tentada na mesma
        state["fail"] = False                                           # o Inventory voltou
        saga.retry_pending()
        self.assertEqual(saga.pending_count(), 0)

    def test_unexpected_error_in_a_step_is_compensated(self):
        h = Harness(charge=RuntimeError("bug"))
        result = h.saga().run(dict(ORDER))
        self.assertFalse(result.ok)
        self.assertIn("release", h.calls)


if __name__ == "__main__":
    unittest.main()
