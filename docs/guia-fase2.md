# Guia da Fase 2 (Parte II): Inventory + Saga

Para o grupo perceber **o que foi feito, porquê, e como pôr a funcionar** nos dois clusters.

## 1. O problema que a fase 2 resolve

Antes, o Order cobrava e confirmava sem saber se ainda havia bilhetes. Com 1000 pessoas a comprar 20 bilhetes,
vendiam-se mais do que existiam. Agora cada compra passa por uma **Saga**: três passos, e se um falhar, desfazem-se
os anteriores. Não existe uma transação única entre serviços (cada um tem os seus dados), por isso "desfazer" é feito
por **operações de compensação**.

## 2. O que foi feito, passo a passo

1. **Inventory (novo, porta 8005)** – `inventory/app.py`. Guarda `event_id`, `total_tickets`, `available_tickets`.
   - `reserve` desconta bilhetes. O "há stock? então desconta" corre dentro de **um lock**, por isso é atómico.
   - `release` devolve-os. Ambos usam o `order_id` como chave: repetir o pedido (retry/timeout) **não** desconta nem devolve duas vezes.
   - `stock` cria/redefine o stock de um evento (usado para configurar o teste de 20 bilhetes).
   - Stock inicial em `inventory/seed.json`. Métricas: pedidos recebidos, reservas por resultado, bilhetes disponíveis, uptime.
2. **Payment: reembolso** – `payment/app.py`, `POST /payments/refund`. Se o Payment demorar mais que o timeout do Order
   e depois acabar a cobrar, o cliente pagava sem bilhete. Agora o Order manda cancelar; a compra fica marcada como
   cancelada e a cobrança tardia é recusada (métrica `payment_refunds_total`).
3. **Saga (nova lógica)** – `order/saga.py`. Executa reserva → pagamento → confirmação; em falha corre as compensações
   certas (ver tabela no README). Compensações que falham são repetidas em segundo plano. Tem métricas próprias e 8 testes
   unitários sem rede (`order/test_saga.py`).
4. **Order liga tudo** – `order/app.py`: clientes HTTP do Inventory e do refund, `create_order` entrega a compra à Saga,
   histórico da saga em `GET /orders/{id}`, filtros novos em `GET /orders` (usados na validação do teste).
5. **Teste k6** – `k6/saga-test.js`: 20 bilhetes, 1000 VUs ao mesmo tempo, e **validação de consistência** entre Inventory,
   Payment e Order no fim.
6. **Dashboard** – `saga-inventory.json` (24 painéis): sagas/s, compensações, duração por desfecho, stock por evento,
   pedidos ao Inventory, uptime e UP/DOWN.
7. **Docker Compose / Prometheus** – serviço `inventory`, variáveis do Order, `job_name: inventory`.
8. **Kubernetes** – `k8s/apps/inventory.yaml` (+ variáveis em `order.yaml`, imagem em `kustomization.yaml`).
   Cluster global: ServiceMonitor e NetworkPolicy do Inventory, e **limites de CPU redistribuídos** para caber na quota
   de 1500m (a app usa 1050m; sobra para o rolling update e para o Job de teste).
9. **Teste no cluster global sem kubectl** – `k8s-global-tests/` é um Job k6 que a UI do ArgoCD corre ao carregar em SYNC.
10. **CI/CD** – o CD passa a construir `inventory`; o CI corre os testes da Saga (sem falhas e com falhas) e valida os 3
    conjuntos de manifests. `k8s-global-tests/saga-test.js` tem de ser igual a `k6/saga-test.js` (o CI verifica).

## 3. Como ler as métricas (perguntas típicas da demonstração)

| Pergunta | Onde ver |
|---|---|
| Quantos pedidos recebe o Order / Inventory? | `order_requests_total`, `inventory_requests_total` (painel "Pedidos recebidos pelo Inventory") |
| Quantos pedidos faz o Order ao Payment / Inventory? | `payment_client_requests_total`, `inventory_client_requests_total` |
| Quantas compras foram concluídas / abortadas? | `saga_transactions_success_total`, `saga_transactions_aborted_total{reason}` |
| Quantas compensações e com que resultado? | `saga_compensations_executed_total{action,outcome}` |
| Quanto demora uma saga boa vs compensada? | `saga_duration_seconds{outcome}` (p95 no dashboard) |
| Há quanto tempo está ligado (ON)? | `order_uptime_seconds`, `inventory_uptime_seconds` (voltam a 0 num reinício) |
| Esteve em baixo (OFF)? | `up == 0` no Prometheus (painel "UP / DOWN ao longo do tempo") |

## 4. Pôr a funcionar

**Docker-compose** (a vossa máquina): `docker compose up -d --build`, depois os comandos de teste do README (secção 1).

**Cluster local** (o Mac do colega): merge em `main` → o CD constrói as imagens → `ticketmei-inventory` em Public no GHCR →
ArgoCD sincroniza → `bash scripts/run-saga-test-k8s.sh`.

**Cluster global**:
1. Merge para `main` (PR). Esperar que o CD acabe (constrói `inventory` e `order`, commit "chore(k8s): deploy ...").
2. GHCR: `ticketmei-inventory` → Package settings → Public.
3. ArgoCD `grupo04-ticketmei` → REFRESH (Hard Refresh) → SYNC. Verificar que há 6 deployments + redis a Running.
4. Criar a app `grupo04-saga-test` (README secção 3, passo 4) e carregar em SYNC; ler os LOGS do pod.
5. Importar o dashboard `saga-inventory.json` no Grafana do cluster.

## 5. Se algo falhar

| Sintoma | Causa provável | Solução |
|---|---|---|
| `ImagePullBackOff` no inventory | pacote GHCR privado ou CD ainda não correu | pôr Public; esperar o CD (a tag `latest` só existe depois do 1.º build) |
| `exceeded quota` no ArgoCD | soma dos limites > 1500m | não aumentar limites em `k8s-global/patches/resources.yaml` sem reduzir outros |
| Order devolve 503 "Inventory service unavailable" | inventory ainda a arrancar / NetworkPolicy | `kubectl get pods`; no global, ver Events no ArgoCD |
| Teste da Saga: `Não consegui configurar o stock` | URL do Inventory errado | ver `ORDER_URL`/`INVENTORY_URL`/`PAYMENT_URL` do teste |
| Muitos `409` numa compra normal | stock do evento esgotado por testes anteriores | `POST /inventory/stock` com `"reset":true` (ou reiniciar o pod) |
| Job do teste não cria no ArgoCD | AppProject sem permissão para Job/ConfigMap | pedir à docente para permitir `batch/Job` no projeto grupo04 |

## 6. O que a Fase 2 não faz

Raft (fase 3) e persistência: os dados estão em memória. O stock só é seguro com **1 réplica** de Inventory.
