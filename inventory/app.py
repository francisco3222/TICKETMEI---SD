"""Inventory service – stock de bilhetes por evento (Parte II, fase 2).

Para que serve: é o serviço que garante que NUNCA se vendem mais bilhetes do que existem
(sem overbooking). O Order reserva aqui os bilhetes ANTES de cobrar (passo 1 da Saga) e, se o
pagamento falhar, devolve-os (transação compensatória).

Endpoints
  POST /inventory/reserve   {"event_id", "quantity", "order_id"} -> 201 reservado | 409 esgotado | 404 evento desconhecido
  POST /inventory/release   {"order_id"}                          -> 200 libertado (idempotente)
  GET  /inventory/{event_id}                                      -> stock do evento
  GET  /inventory                                                 -> stock de todos os eventos
  POST /inventory/stock     {"event_id", "total_tickets", "reset"?} -> cria/ajusta o stock de um evento
  GET  /health, GET /metrics

Modelo de dados (enunciado): event_id, total_tickets, available_tickets.
Guardamos também as reservas (order_id -> event_id, quantity, estado), por duas razões:
  * IDEMPOTÊNCIA: o Order pode repetir um pedido (retry/timeout). A mesma reserva repetida não
    desconta duas vezes e a mesma libertação repetida não devolve duas vezes.
  * AUDITORIA: no fim dos testes confirma-se que stock disponível = total - reservas ativas.

Concorrência: um único Lock protege "verificar stock + descontar", por isso 1000 pedidos em
simultâneo para 20 bilhetes dão exatamente 20 reservas (as outras recebem 409).

NOTA: os dados estão em memória do processo -> 1 réplica no Kubernetes (réplicas replicadas só
com consenso, que é a fase 3/Raft).
"""

import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import perf_counter
from urllib.parse import unquote, urlsplit

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

PORT = int(os.getenv("PORT", "8005"))
SEED_FILE = Path(os.getenv("INVENTORY_SEED_FILE", Path(__file__).with_name("seed.json")))
MAX_BODY_BYTES = 10_000
MAX_QUANTITY = int(os.getenv("MAX_TICKETS_PER_RESERVATION", "10"))
STARTED_AT = time.time()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [inventory] %(levelname)s %(message)s")
log = logging.getLogger("inventory")
threading.stack_size(512 * 1024)

# ---------------------------------------------------------------- métricas (o que cada uma mede)
inventory_requests = Counter(
    "inventory_requests",
    "Pedidos recebidos pelo Inventory, por método, endpoint e código HTTP (= nº de pedidos que recebe).",
    ("method", "endpoint", "http_status"),
)
inventory_request_duration = Histogram(
    "inventory_request_duration_seconds",
    "Tempo a tratar cada pedido (latência do Inventory).",
    ("endpoint",),
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
inventory_reservations = Counter(
    "inventory_reservations",
    "Resultado dos pedidos de reserva: success, duplicate (idempotente), sold_out, unknown_event, invalid.",
    ("result",),
)
inventory_releases = Counter(
    "inventory_releases",
    "Resultado dos pedidos de libertação: released, already_released, unknown_reservation.",
    ("result",),
)
inventory_tickets_reserved = Counter("inventory_tickets_reserved", "Bilhetes reservados desde o arranque (soma das quantidades).")
inventory_tickets_released = Counter("inventory_tickets_released", "Bilhetes devolvidos ao stock (compensações) desde o arranque.")
inventory_available_gauge = Gauge("inventory_available_tickets", "Bilhetes ainda disponíveis, por evento.", ("event_id",))
inventory_total_gauge = Gauge("inventory_total_tickets", "Total de bilhetes do evento.", ("event_id",))
inventory_uptime = Gauge("inventory_uptime_seconds", "Segundos desde que o serviço arrancou (tempo ON; se o pod reinicia, volta a 0).")
inventory_uptime.set_function(lambda: time.time() - STARTED_AT)

# ---------------------------------------------------------------- dados (exclusivos deste serviço)
STOCK = {}           # event_id -> {"event_id", "total_tickets", "available_tickets"}
RESERVATIONS = {}    # order_id -> {"order_id", "event_id", "quantity", "status": RESERVED|RELEASED, ...}
LOCK = threading.Lock()


class ApiError(Exception):
    def __init__(self, status, message, **extra):
        super().__init__(message)
        self.status = status
        self.message = message
        self.extra = extra


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _publish_gauges(event_id):
    """Atualiza os gauges Prometheus do evento (chamar com o LOCK já tomado)."""
    item = STOCK[event_id]
    inventory_available_gauge.labels(event_id).set(item["available_tickets"])
    inventory_total_gauge.labels(event_id).set(item["total_tickets"])


def _stock_view(event_id):
    """Vista do stock + contagens de reservas (chamar com o LOCK já tomado)."""
    item = dict(STOCK[event_id])
    active = [r for r in RESERVATIONS.values() if r["event_id"] == event_id and r["status"] == "RESERVED"]
    released = [r for r in RESERVATIONS.values() if r["event_id"] == event_id and r["status"] == "RELEASED"]
    item["reserved_tickets"] = sum(r["quantity"] for r in active)
    item["active_reservations"] = len(active)
    item["released_reservations"] = len(released)
    return item


def _require_dict(payload):
    if not isinstance(payload, dict):
        raise ApiError(400, "Body must be a JSON object")
    return payload


def _require_str(payload, key):
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ApiError(400, f"{key} is required")
    return value.strip()


def _require_int(payload, key, minimum):
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ApiError(400, f"{key} must be an integer >= {minimum}")
    return value


# ---------------------------------------------------------------- lógica
def reserve(payload):
    """Passo 1 da Saga: desconta `quantity` bilhetes do evento, de forma atómica."""
    payload = _require_dict(payload)
    try:
        event_id = _require_str(payload, "event_id")
        quantity = _require_int(payload, "quantity", 1)
        order_id = _require_str(payload, "order_id")
        if quantity > MAX_QUANTITY:
            raise ApiError(400, f"quantity cannot exceed {MAX_QUANTITY}")
    except ApiError:
        inventory_reservations.labels("invalid").inc()
        raise

    with LOCK:
        existing = RESERVATIONS.get(order_id)
        if existing:
            # Pedido repetido (retry do Order): devolve a reserva já feita, sem descontar outra vez.
            if existing["status"] == "RESERVED" and existing["event_id"] == event_id and existing["quantity"] == quantity:
                inventory_reservations.labels("duplicate").inc()
                return 200, dict(existing, available_tickets=STOCK[event_id]["available_tickets"])
            inventory_reservations.labels("invalid").inc()
            raise ApiError(409, "order_id already used with a different reservation or already released")
        item = STOCK.get(event_id)
        if item is None:
            inventory_reservations.labels("unknown_event").inc()
            raise ApiError(404, f"Event '{event_id}' has no stock configured")
        if item["available_tickets"] < quantity:
            inventory_reservations.labels("sold_out").inc()
            raise ApiError(409, "Not enough tickets available", available_tickets=item["available_tickets"])
        item["available_tickets"] -= quantity
        reservation = {
            "order_id": order_id, "event_id": event_id, "quantity": quantity,
            "status": "RESERVED", "reserved_at": _now(), "released_at": None,
        }
        RESERVATIONS[order_id] = reservation
        _publish_gauges(event_id)
        result = dict(reservation, available_tickets=item["available_tickets"])
    inventory_reservations.labels("success").inc()
    inventory_tickets_reserved.inc(quantity)
    return 201, result


def release(payload):
    """Transação compensatória da Saga: devolve ao stock os bilhetes da reserva `order_id`.

    Idempotente: libertar duas vezes a mesma reserva só devolve os bilhetes uma vez."""
    payload = _require_dict(payload)
    order_id = _require_str(payload, "order_id")
    with LOCK:
        reservation = RESERVATIONS.get(order_id)
        if reservation is None:
            # Nunca houve reserva (ex.: o pedido de reserva perdeu-se antes de chegar): nada a devolver.
            inventory_releases.labels("unknown_reservation").inc()
            return 200, {"order_id": order_id, "status": "NOT_FOUND", "released": False}
        if reservation["status"] == "RELEASED":
            inventory_releases.labels("already_released").inc()
            return 200, dict(reservation, released=False)
        item = STOCK[reservation["event_id"]]
        item["available_tickets"] = min(item["total_tickets"], item["available_tickets"] + reservation["quantity"])
        reservation["status"] = "RELEASED"
        reservation["released_at"] = _now()
        _publish_gauges(reservation["event_id"])
        result = dict(reservation, released=True, available_tickets=item["available_tickets"])
    inventory_releases.labels("released").inc()
    inventory_tickets_released.inc(result["quantity"])
    return 200, result


def set_stock(payload):
    """Cria ou ajusta o stock de um evento (usado para configurar os testes).

    reset=true -> volta a ter todos os bilhetes disponíveis e apaga as reservas desse evento."""
    payload = _require_dict(payload)
    event_id = _require_str(payload, "event_id")
    total = _require_int(payload, "total_tickets", 0)
    reset = payload.get("reset", False) is True
    with LOCK:
        item = STOCK.get(event_id)
        if item is None or reset:
            for order_id in [o for o, r in RESERVATIONS.items() if r["event_id"] == event_id]:
                del RESERVATIONS[order_id]
            STOCK[event_id] = {"event_id": event_id, "total_tickets": total, "available_tickets": total}
        else:
            reserved = item["total_tickets"] - item["available_tickets"]
            if total < reserved:
                raise ApiError(409, f"total_tickets cannot be lower than the {reserved} tickets already reserved")
            item["total_tickets"] = total
            item["available_tickets"] = total - reserved
        _publish_gauges(event_id)
        result = _stock_view(event_id)
    log.info("Stock set: %s (reset=%s)", result, reset)
    return 200, result


def load_seed():
    try:
        seed = json.loads(SEED_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        log.warning("Sem ficheiro de stock inicial (%s): arranca vazio", SEED_FILE)
        return
    with LOCK:
        for entry in seed:
            STOCK[entry["event_id"]] = {
                "event_id": entry["event_id"],
                "total_tickets": int(entry["total_tickets"]),
                "available_tickets": int(entry["total_tickets"]),
            }
            _publish_gauges(entry["event_id"])
    log.info("Stock inicial carregado: %s eventos", len(seed))


# ---------------------------------------------------------------- HTTP
class InventoryHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path.rstrip("/") or "/"
        if path == "/metrics":
            self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            return
        started = perf_counter()
        method, endpoint = "GET", "unknown"
        if path == "/health":
            endpoint, status, result = "/health", 200, {"status": "ok", "uptime_seconds": round(time.time() - STARTED_AT)}
        elif path == "/inventory":
            endpoint, status = "/inventory", 200
            with LOCK:
                result = [_stock_view(e) for e in sorted(STOCK)]
        elif path.startswith("/inventory/"):
            endpoint = "/inventory/{event_id}"
            event_id = unquote(path.removeprefix("/inventory/"))
            with LOCK:
                result = _stock_view(event_id) if event_id in STOCK else None
            status, result = (200, result) if result else (404, {"error": f"Event '{event_id}' not found"})
        else:
            status, result = 404, {"error": "Not found"}
        self._finish(method, endpoint, status, result, started)

    def do_POST(self):
        started = perf_counter()
        path = urlsplit(self.path).path.rstrip("/")
        handlers = {
            "/inventory/reserve": reserve,
            "/inventory/release": release,
            "/inventory/stock": set_stock,
        }
        handler = handlers.get(path)
        if handler is None:
            self._finish("POST", "unknown", 404, {"error": "Not found"}, started)
            return
        try:
            status, result = handler(self._read_json())
        except ApiError as error:
            status, result = error.status, dict(error.extra, error=error.message)
        self._finish("POST", path, status, result, started)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY_BYTES:
            raise ApiError(413, "Payload too large")
        try:
            return json.loads(self.rfile.read(length) or b"null")
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise ApiError(400, "Invalid JSON")

    def _finish(self, method, endpoint, status, result, started):
        self._send(status, json.dumps(result).encode("utf-8"), "application/json; charset=utf-8")
        inventory_requests.labels(method, endpoint, str(status)).inc()
        inventory_request_duration.labels(endpoint).observe(perf_counter() - started)

    def _send(self, status, body, content_type):
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, format, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 2048    # o teste da Saga manda 1000 pedidos no mesmo segundo


if __name__ == "__main__":
    load_seed()
    for result in ("success", "duplicate", "sold_out", "unknown_event", "invalid"):
        inventory_reservations.labels(result)        # séries a 0 desde o arranque
    for result in ("released", "already_released", "unknown_reservation"):
        inventory_releases.labels(result)
    log.info("Inventory service listening on :%s", PORT)
    Server(("0.0.0.0", PORT), InventoryHandler).serve_forever()
