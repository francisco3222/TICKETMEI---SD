# TicketMEI – Sistemas Distribuídos 2026/2027 (MEI)

Grupo 04: Andre · Adelino · Leandro

Plataforma de venda de bilhetes em **microsserviços**, com **Saga orquestrada**, **circuit breaker + retry com jitter**,
**rate limiter em Redis**, CI/CD (GitHub Actions → GHCR → ArgoCD) e monitorização (Prometheus + Grafana).
Corre em **docker-compose**, no **cluster Kubernetes local** e no **cluster global da UMa** (grupo04).

> Guia passo a passo da fase 2 (o que foi feito e porquê): [`docs/guia-fase2.md`](docs/guia-fase2.md)

## Estado do projeto

| Parte | Conteúdo | Estado |
|---|---|---|
| Parte I | Catalog, Gateway + rate limiter (Redis), Order, Notification (RabbitMQ), k8s, CI/CD, ArgoCD | feito |
| Parte II – Fase 1 | Payment com falhas injetáveis, circuit breaker + retry com jitter, teste k6 | feito |
| Parte II – Fase 2 | **Inventory, Saga orquestrada com compensações, teste k6 (20 bilhetes / 1000 VUs), clusters local e global** | feito |
| Parte II – Fase 3 | Raft (opcional, 3 réplicas do Inventory) | por fazer |

## Arquitetura

```
cliente ─► api-gateway:8000 ─► catalog:8001                     (rate limiter: redis:6379, 5 POST /orders/s por IP → 429)
                │
                └─► order:8002  (ORQUESTRADOR DA SAGA)
                       │ 0. GET /events/{id} ─────────────────────────► catalog      (valida o evento e lê o preço)
                       │ 1. POST /inventory/reserve  ─────────────────► inventory:8005   compensação: POST /inventory/release
                       │ 2. POST /payments  [circuit breaker + retry] ─► payment:8004     compensação: POST /payments/refund
                       └ 3. CONFIRMED + OrderCreated ─► RabbitMQ (orders.exchange) ─► notification:8003 (envia o email)
```

Só o API Gateway é público. Inventory e Payment só são acessíveis dentro da rede (docker/cluster).

| Serviço | Porta | Endpoints | Para que serve |
|---|---|---|---|
| api-gateway | 8000 | `GET /events`, `GET /events/{id}`, `POST/GET /orders`, `GET /orders/{id}`, `/health`, `/metrics` | entrada única, rate limiter |
| catalog | 8001 | `GET /events`, `GET /events/{id}`, `/metrics` | lista de eventos e preços |
| order | 8002 | `POST /orders`, `GET /orders` (filtros `customer_id`, `customer_id_prefix`, `event_id`, `status`), `GET /orders/{id}`, `GET /circuit-breaker`, `/health`, `/metrics` | orquestra a Saga |
| inventory | 8005 | `POST /inventory/reserve`, `POST /inventory/release`, `GET /inventory/{event_id}`, `GET /inventory`, `POST /inventory/stock`, `/health`, `/metrics` | stock de bilhetes, sem overbooking |
| payment | 8004 | `POST /payments`, `POST /payments/refund`, `GET /payments[/{id}]`, `POST/GET /payments/configure-faults`, `/health`, `/metrics` | simula cobranças e falhas |
| notification | 8003 | `/metrics` (consome a fila `order_created`) | email de confirmação (simulado) |

## Saga de checkout (Parte II, fase 2)

O Order é o **orquestrador**: executa os passos por ordem e, se um falhar, desfaz os anteriores.

| Passo | Serviço | Ação | Compensação se falhar a seguir |
|---|---|---|---|
| 1 | Inventory | `POST /inventory/reserve` (desconta bilhetes) | `POST /inventory/release` (devolve-os) |
| 2 | Payment | `POST /payments` (circuit breaker + retry) | `POST /payments/refund` (cancela/reembolsa) |
| 3 | Order | estado `CONFIRMED` + `OrderCreated` no RabbitMQ | – (último passo) |

| O que acontece | Resposta ao cliente | Compensação |
|---|---|---|
| tudo bem | `201` CONFIRMED | – |
| bilhetes esgotados (passo 1) | `409 {"error":"Not enough tickets available"}` | nada a desfazer |
| Payment falha / timeout | `502 Payment failed` | liberta bilhetes **e** cancela cobrança |
| circuito OPEN | `503 {"error":"Payment system unavailable, try again later"}` | liberta bilhetes (Payment nem foi chamado) |
| Inventory não responde | `503` | liberta por segurança (idempotente) |

Garantias:
- **Sem overbooking**: o Inventory decide "há stock? desconta" dentro de um único lock.
- **Idempotência**: reserve/release usam o `order_id`; repetir não desconta nem devolve duas vezes.
- **Sem cobrar sem bilhete**: se o Payment demorar mais que o timeout e depois acabar, o `refund` deixa a compra
  marcada como cancelada e essa cobrança tardia é **recusada**.
- **Compensação que falha** (ex.: Inventory em baixo) fica numa lista e é repetida de 5 em 5 s
  (métrica `saga_compensations_pending`).
- `GET /orders/{id}` mostra o **histórico da saga** (cada passo com hora e estado).

Código: `order/saga.py` (lógica, testada sem rede em `order/test_saga.py`), `order/app.py` (ligações HTTP),
`inventory/app.py`, `payment/app.py` (`/payments/refund`).

### Métricas Prometheus da Saga

| Métrica | O que mede |
|---|---|
| `saga_transactions_initiated_total` | checkouts iniciados |
| `saga_transactions_success_total` | sagas concluídas (CONFIRMED) |
| `saga_transactions_aborted_total{reason}` | abortadas: `out_of_stock`, `circuit_open`, `payment_failed`, `payment_rejected`, `inventory_unavailable` |
| `saga_compensations_executed_total{action,outcome}` | compensações: `release_inventory`/`refund_payment` × `success`/`failed` |
| `saga_duration_seconds{outcome}` | duração: `success`, `compensated`, `rejected`, `compensation_failed` |
| `saga_step_duration_seconds{step}` | duração de cada passo |
| `inventory_available_tickets{event_id}` | stock disponível |
| `inventory_requests_total`, `inventory_reservations_total{result}` | pedidos recebidos e resultado das reservas |
| `order_uptime_seconds`, `inventory_uptime_seconds`, `up` | tempo ligado (ON) e disponibilidade (`up == 0` = OFF) |

Dashboard: **TicketMEI - Saga & Inventory** (`k8s/monitoring/grafana/dashboards/saga-inventory.json`).

## Estrutura do repositório

```
api-gateway/ catalog/ order/ inventory/ payment/ notification/   código + Dockerfile (build a partir da raiz)
order/circuit_breaker.py  order/saga.py                           circuit breaker/retry e Saga (+ test_*.py)
inventory/seed.json                                               stock inicial por evento
data/events.json                                                  dados do Catalog
docker-compose.yml  prometheus/                                   stack local (compose)
k8s/                       cluster LOCAL (ArgoCD local vigia esta pasta)
  apps/                    serviços + TAGS das imagens (partilhado pelos dois clusters; o CD atualiza)
k8s-global/                cluster GLOBAL (grupo04): reutiliza k8s/apps + Redis, ServiceMonitors,
                           NetworkPolicies, Ingress, credenciais RabbitMQ via Secret, quotas
k8s-global-tests/          Job do teste da Saga para correr no cluster global (aplicação ArgoCD manual)
argocd/                    Applications: application.yaml (local), application-global.yaml,
                           application-global-tests.yaml
k6/                        smoke, order, rate-limit, load, circuit-breaker, saga
scripts/                   circuit-breaker-check.sh, run-saga-test-k8s.sh
.github/workflows/         ci.yml (testes) e cd.yml (build → GHCR → tags)
docs/guia-fase2.md         guia passo a passo da fase 2
```

---

## 1. Correr localmente com docker-compose (Windows / Mac / Linux)

```powershell
docker compose up -d --build
docker compose ps                      # todos "running" (rabbitmq "healthy")
```
Grafana http://localhost:3000 (admin/admin) · Prometheus http://localhost:9090 · RabbitMQ http://localhost:15672 (guest/guest)

Comprar um bilhete (PowerShell) e ver o stock:
```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType 'application/json' `
  -Body '{"customer_id":"c1","event_id":"evt-101","quantity":2,"email":"c1@ticketmei.pt"}'
Invoke-RestMethod http://localhost:8005/inventory/evt-101
```

### Testes

```powershell
docker compose --profile testing run --rm k6 run smoke-test.js            # ~30 s
docker compose --profile testing run --rm k6 run order-test.js            # ~1 min
docker compose --profile testing run --rm k6 run rate-limit-test.js       # ~20 s  (~75 % de 429)
docker compose --profile testing run --rm k6 run circuit-breaker-test.js  # 5 min (-e FAULT=latency para 10 s de atraso)
docker compose --profile testing run --rm k6 run saga-test.js             # ~15 s: 20 bilhetes, 1000 VUs
docker compose --profile testing run --rm -e PAYMENT_ERROR_RATE=1 k6 run saga-test.js   # ~40 s: com compensações
docker run --rm -v "${PWD}/order:/app" -w /app python:3.12-slim python -m unittest -v test_circuit_breaker test_saga
```

### Teste da Saga (`k6/saga-test.js`)

1. Configura `evt-104` com **20 bilhetes** (`POST /inventory/stock`).
2. **1000 VUs** tentam comprar 1 bilhete cada, todos no mesmo instante (vai direto ao Order: o rate limiter do gateway
   rejeitaria quase tudo com 429).
3. Valida a **consistência Inventory / Payment / Order**: exatamente 20 CONFIRMED; `disponíveis = total − vendidos`;
   cada CONFIRMED tem 1 pagamento SUCCESS com o valor certo; nenhum cliente cobrado sem bilhete; nenhuma saga a meio;
   todas as compras FAILED compensadas. Falha o teste (threshold) se algo falhar.
4. Compara a latência das sagas `saga_latency_success` / `saga_latency_compensated` / `saga_latency_sold_out`.

Dois cenários: **sem falhas** (20 vendidas, 980 recusadas no passo 1 com 409: nada reservado, nada a compensar) e
**`PAYMENT_ERROR_RATE=1`** (o Payment falha 8 s e recupera: as reservas são compensadas milhares de vezes, o circuit
breaker abre, os clientes repetem e no fim há **exatamente 20** vendas, sem bilhetes presos).

> Nota sobre o enunciado: este pede "980 passam por transações compensatórias". Quem fica sem bilhete falha logo no
> passo 1, antes de existir algo para compensar. As compensações reais acontecem quando o pagamento falha **depois**
> de reservar, e é isso que o segundo cenário mostra.

### Circuit breaker

Parâmetros (variáveis de ambiente do Order): falhas ≥ 50 % ou chamadas lentas (> 1,5 s) ≥ 80 % na janela de 20
(mínimo 10) abrem o circuito; 10 s depois passa a semi-aberto (3 pedidos de teste); retry com *full jitter*
(3 tentativas, 0,1 s base, 1 s máx.) que pára quando o circuito abre. Injetar falhas:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8004/payments/configure-faults -ContentType 'application/json' -Body '{"error_rate":0.8}'
Invoke-RestMethod -Method Post -Uri http://localhost:8004/payments/configure-faults -ContentType 'application/json' -Body '{"latency_ms":10000}'
Invoke-RestMethod -Method Post -Uri http://localhost:8004/payments/configure-faults -ContentType 'application/json' -Body '{"error_rate":0,"latency_ms":0}'
Invoke-RestMethod http://localhost:8002/circuit-breaker
```
Verificação rápida: `bash scripts/circuit-breaker-check.sh`.

---

## 2. Cluster Kubernetes LOCAL (Mac / Linux / Docker Desktop com Kubernetes a funcionar)

1. GitHub → Settings → Actions → General → *Workflow permissions* → **Read and write**.
2. Fazer merge para `main`. O CD (`cd.yml`) corre os testes, constrói as imagens alteradas (amd64 + arm64) e publica no
   GHCR com tag = Git SHA; depois faz commit das tags em `k8s/apps/kustomization.yaml`.
   Na primeira vez: Actions → CD → *Run workflow* (build_all).
3. Em github.com/francisco3222 → *Packages*: pôr cada `ticketmei-*` (incluindo **`ticketmei-inventory`**) em **Public**.
4. Instalar o ArgoCD e registar a aplicação (uma única vez):
   ```bash
   kubectl create namespace argocd
   kubectl apply -n argocd -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml
   kubectl apply -n argocd -f argocd/application.yaml
   kubectl get pods -n ticketmei
   ```
5. Testar a Saga dentro do cluster (Job k6):
   ```bash
   bash scripts/run-saga-test-k8s.sh                              # sem falhas
   PAYMENT_ERROR_RATE=1 bash scripts/run-saga-test-k8s.sh         # com compensações
   ```
   Grafana: `kubectl port-forward -n ticketmei svc/grafana 3000:3000` (dashboards já provisionados).

## 3. Cluster GLOBAL (UMa, grupo04, rede UMa ou VPN)

As credenciais nunca vão para o Git (`.gitignore` bloqueia `*ClusterCredentials*` e `*.docx`). O RabbitMQ usa o Secret
`grupo04-user-user-credentials` que já existe no namespace.

| | Local (`k8s/`) | Global (`k8s-global/`) |
|---|---|---|
| Namespace | `ticketmei` | `grupo04` |
| Serviços e tags | `k8s/apps` | os mesmos (`../k8s/apps`) |
| RabbitMQ | o nosso | do cluster, vhost `/grupo04` |
| Prometheus/Grafana | os nossos | do cluster (`ServiceMonitor` + `NetworkPolicy`) |
| Entrada | LoadBalancer `localhost:8000` | Ingress `http://grupo04-ticketmei.10.2.15.161.nip.io` |
| Quota | – | `limits.cpu` 1500m → total da app 1050m (`k8s-global/patches/resources.yaml`) |

Passos:
1. Fazer merge para `main` (o CD constrói **inventory** e **order** e atualiza as tags) e pôr `ticketmei-inventory` em **Public** no GHCR.
2. A aplicação `grupo04-ticketmei` (path `k8s-global`) já existe no ArgoCD: *REFRESH* → *SYNC*; o inventory aparece sozinho
   (http://argocd.10.2.15.161.nip.io).
3. Verificar: `http://grupo04-ticketmei.10.2.15.161.nip.io/events`, e comprar:
   ```powershell
   Invoke-RestMethod -Method Post -Uri http://grupo04-ticketmei.10.2.15.161.nip.io/orders -ContentType 'application/json' `
     -Body '{"customer_id":"c1","event_id":"evt-101","quantity":1,"email":"c1@ticketmei.pt"}'
   ```
4. **Teste da Saga no cluster global (sem kubectl)**: ArgoCD → *+ NEW APP* → Name `grupo04-saga-test`, Project `grupo04`,
   Sync **Manual**, Repository `https://github.com/francisco3222/TICKETMEI---SD.git`, Revision `main`, Path
   **`k8s-global-tests`**, Cluster `https://kubernetes.default.svc`, Namespace `grupo04` → CREATE → **SYNC**.
   Abrir o pod `saga-test-…` → **LOGS**: aparece a validação de consistência. Para o cenário com compensações, mudar
   `PAYMENT_ERROR_RATE` para `"1"` em `k8s-global-tests/saga-test-job.yaml`, push e novo SYNC.
5. Dashboards: Grafana do cluster (http://grafana.10.2.15.161.nip.io) → *Import* → carregar os 5 JSON de
   `k8s/monitoring/grafana/dashboards/` e escolher a datasource Prometheus (usam a variável `${datasource}`).

Um push em `main` atualiza **os dois clusters**: o CD só muda as tags em `k8s/apps/kustomization.yaml`.

### CI/CD

```
git push main ─► ci.yml (py_compile, testes unitários, compose + /metrics + k6 smoke/rate-limit/CB/Saga,
                         kustomize + kubeconform dos 3 manifests)
              ─► cd.yml: paths-filter por serviço ─► build (amd64+arm64) ─► GHCR :<git sha>
                         ─► kustomize edit set image ─► commit "[skip ci]" ─► ArgoCD sincroniza (rolling update)
```

## Limitações conhecidas

- Dados em memória (Order, Payment, Inventory): um reinício apaga-os. **Inventory, Order e Payment com 1 réplica**
  de propósito (várias réplicas teriam stock/compras diferentes); replicar o stock com segurança é a fase 3 (Raft).
- O Order tem uma lista de compras que só cresce; em testes muito longos convém reiniciá-lo.
- Se o pagamento for aceite mas o RabbitMQ falhar, a compra fica CONFIRMED sem email (solução: padrão *Outbox*).
- Teste da Saga no cluster global: o Order tem 0,3 CPU (quota), por isso os tempos de resposta com 1000 VUs são maiores
  do que no portátil; o resultado (exatamente 20 vendas, dados consistentes) mantém-se.
- Fase 3 (Raft) não implementada.

## Utilização de IA

- Descrição base e ficheiros iniciais do enunciado: Google Gemini (fornecido pela docente).
- Fase 2 da Parte I, fase 3 da Parte I (rate limiter, k8s, CD, ArgoCD) e fase 1 da Parte II (Payment, circuit breaker):
  gerado com apoio do Claude (Anthropic) e revisto pelo grupo.
- Parte II, fase 2 (Inventory, Saga, reembolso no Payment, testes unitários e k6 da Saga, dashboard, manifestos dos
  dois clusters, Job de teste, CI/CD, este README e o guia): gerado com apoio do Claude (Anthropic) e revisto pelo grupo.
