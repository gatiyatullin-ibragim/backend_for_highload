#!/usr/bin/env bash
# Разворачивает SIS 4 в текущий kube-контекст (проверено на kind).
#   kind create cluster --name sis4
#   docker build -t notification-service:sis4 . && kind load docker-image --name sis4 notification-service:sis4
#   k8s/deploy.sh
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl apply -f k8s/00-namespace.yaml -f k8s/05-priority.yaml
# init-скрипты PostgreSQL берём прямо из db/sql (схема SIS 3 + расширения SIS 2 и SIS 4)
kubectl -n sis4 create configmap pg-init \
  --from-file=01_schema.sql=db/sql/v2_schema.sql \
  --from-file=02_indexes.sql=db/sql/v2_indexes.sql \
  --from-file=03_sis2.sql=db/sql/sis2_extension.sql \
  --from-file=04_sis4.sql=db/sql/sis4_extension.sql \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/10-postgres.yaml -f k8s/20-redis.yaml -f k8s/30-kafka.yaml
kubectl -n sis4 rollout status statefulset/postgres --timeout=180s
kubectl -n sis4 rollout status statefulset/kafka --timeout=180s
kubectl -n sis4 wait --for=condition=complete job/kafka-topics --timeout=180s
kubectl apply -f k8s/40-api.yaml -f k8s/50-worker.yaml
# worker масштабируется по лагу Kafka (KEDA); без KEDA — запасной вариант по CPU
if kubectl get crd scaledobjects.keda.sh >/dev/null 2>&1; then
  kubectl apply -f k8s/60-worker-keda.yaml
else
  kubectl apply -f k8s/51-worker-hpa-cpu.yaml
fi
kubectl -n sis4 rollout status deploy/notification-api --timeout=180s
kubectl -n sis4 rollout status deploy/notification-worker --timeout=180s
kubectl -n sis4 get pods,hpa
