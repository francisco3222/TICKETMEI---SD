#!/usr/bin/env bash
# Corre o teste k6 da Saga (1000 VUs, 20 bilhetes) como Job DENTRO de um cluster Kubernetes onde se tem kubectl
# (cluster local: Docker Desktop / k3s / k3d / Mac). No cluster global usa-se a aplicação ArgoCD
# "grupo04-saga-test" (ver README), porque aí não precisamos de kubectl.
#
#   bash scripts/run-saga-test-k8s.sh                      # namespace ticketmei, sem falhas no Payment
#   NS=ticketmei PAYMENT_ERROR_RATE=1 bash scripts/run-saga-test-k8s.sh   # com compensações
set -euo pipefail
NS=${NS:-ticketmei}
PAYMENT_ERROR_RATE=${PAYMENT_ERROR_RATE:-0}
BUYERS=${BUYERS:-1000}
cd "$(dirname "$0")/.."

kubectl -n "$NS" delete job saga-test --ignore-not-found
kubectl -n "$NS" create configmap saga-test-script --from-file=saga-test.js=k6/saga-test.js --dry-run=client -o yaml | kubectl -n "$NS" apply -f -
# O Job de k8s-global-tests/ serve de modelo; só mudamos as variáveis de ambiente.
sed -e "s/value: \"0\"}     # \"1\"/value: \"${PAYMENT_ERROR_RATE}\"}     # \"1\"/" \
    -e "s/name: BUYERS, value: \"1000\"/name: BUYERS, value: \"${BUYERS}\"/" \
    -e '/argocd.argoproj.io/d' -e '/annotations:/d' \
    k8s-global-tests/saga-test-job.yaml | kubectl -n "$NS" apply -f -
echo "A correr (≈ 20 s sem falhas; ≈ 40 s com PAYMENT_ERROR_RATE=1)..."
kubectl -n "$NS" wait --for=condition=Ready pod -l app=saga-test --timeout=120s >/dev/null 2>&1 || true
kubectl -n "$NS" logs -f job/saga-test
kubectl -n "$NS" wait --for=condition=complete job/saga-test --timeout=10s \
  && echo "TESTE OK" || { echo "TESTE FALHOU (ver logs acima)"; exit 1; }
