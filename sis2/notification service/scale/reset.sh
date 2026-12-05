#!/usr/bin/env bash
# Возвращает стенд в исходное состояние между прогонами: HPA заново, 2 API-пода, 1 worker, лаг 0.
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl -n sis4 delete hpa notification-api --ignore-not-found >/dev/null
kubectl apply -f k8s/40-api.yaml -f k8s/50-worker.yaml -f k8s/60-worker-keda.yaml >/dev/null
kubectl -n sis4 scale deploy/notification-api --replicas=2 >/dev/null
kubectl -n sis4 scale deploy/notification-worker --replicas=1 >/dev/null
kubectl -n sis4 rollout status deploy/notification-api --timeout=180s >/dev/null
kubectl -n sis4 rollout status deploy/notification-worker --timeout=180s >/dev/null
for i in $(seq 1 120); do
  lag=$(kubectl -n sis4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group notif-workers 2>/dev/null | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')
  [ "$lag" -lt 100 ] && break
  sleep 5
done
sleep 20  # дать metrics-server забыть старые значения CPU
kubectl -n sis4 get deploy,hpa --no-headers
