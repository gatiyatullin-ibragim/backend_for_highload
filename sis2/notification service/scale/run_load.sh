#!/usr/bin/env bash
# Запускает loadgen как Job внутри кластера и параллельно каждые 5 с снимает:
# реплики/CPU подов (HPA, metrics-server), лаг consumer group, активность PostgreSQL.
#   scale/run_load.sh <name> <loadgen args...>
# Результаты: scale/results/<name>/{load.csv,samples.log,metrics_*.txt}
set -uo pipefail
cd "$(dirname "$0")/.."
name=$1; shift
out=scale/results/$name; mkdir -p "$out"
NS=sis4
kubectl -n $NS delete job loadgen --ignore-not-found --wait >/dev/null
args=$(printf '"%s",' "$@"); args="[${args%,}]"
cat <<YAML | kubectl apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: loadgen, namespace: $NS}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: loadgen
        image: notification-service:sis4
        imagePullPolicy: Never
        command: ["/loadgen"]
        args: $args
        resources:
          requests: {cpu: "2", memory: 256Mi}
          limits: {cpu: "4", memory: 1Gi}
YAML
echo "$*" > "$out/args.txt"
sample() {
  while kubectl -n $NS get job loadgen -o jsonpath='{.status.active}' 2>/dev/null | grep -q 1 || \
        ! kubectl -n $NS get job loadgen -o jsonpath='{.status.conditions[*].type}' 2>/dev/null | grep -qE 'Complete|Failed'; do
    echo "=== $(date +%T)"
    kubectl -n $NS get hpa --no-headers 2>/dev/null | awk '{print "hpa", $1, $4, "replicas=" $7}'
    kubectl -n $NS top pods --no-headers 2>/dev/null | awk '{print "top", $1, $2, $3}'
    kubectl -n $NS exec postgres-0 -- psql -U notif -d notif -Atc \
      "select 'pg', coalesce(wait_event_type,'CPU'), coalesce(wait_event,'-'), state, count(*) from pg_stat_activity where backend_type='client backend' and pid<>pg_backend_pid() group by 2,3,4 order by 5 desc" 2>/dev/null
    kubectl -n $NS exec postgres-0 -- psql -U notif -d notif -Atc \
      "select 'pgstat', xact_commit, tup_inserted, tup_updated, blks_read, blks_hit from pg_stat_database where datname='notif'" 2>/dev/null
    kubectl -n $NS exec postgres-0 -- psql -U notif -d notif -Atc \
      "select 'accepted', count(*) from notifications where status=1" 2>/dev/null
    # очередь PgBouncer: cl_waiting — клиенты, ждущие серверное соединение; maxwait — сколько ждёт старейший
    kubectl -n $NS exec postgres-0 -- env PGPASSWORD=notif psql -h pgbouncer -p 6432 -U notif -d pgbouncer -Atc "SHOW POOLS" 2>/dev/null \
      | awk -F'|' '$1=="notif" {print "pgb_pool cl_active=" $3 " cl_waiting=" $4 " sv_active=" $7 " sv_idle=" $10 " maxwait_ms=" $14*1000+int($15/1000)}'
    kubectl -n $NS exec deploy/redis -- redis-cli info stats 2>/dev/null | awk -F: '/instantaneous_ops_per_sec/ {printf "redis ops=%s", $2} END {print ""}' | tr -d '\r' 
    sleep 4
  done
}
lag() {
  while ! kubectl -n $NS get job loadgen -o jsonpath='{.status.conditions[*].type}' 2>/dev/null | grep -qE 'Complete|Failed'; do
    echo "=== $(date +%T)"
    kubectl -n $NS exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
      --describe --group notif-workers 2>/dev/null | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} NR>1 && $4=="-" && $5 ~ /^[0-9]+$/ {s+=$5; nc++} END {print "lag_total", s+0, "no_commit_partitions", nc+0}'
    sleep 8
  done
}
sample > "$out/samples.log" 2>&1 &
s1=$!
lag > "$out/lag.log" 2>&1 &
s2=$!
kubectl -n $NS wait --for=jsonpath='{.status.active}'=1 job/loadgen --timeout=60s >/dev/null
kubectl -n $NS wait --for=condition=complete job/loadgen --timeout=3600s >/dev/null || true
kubectl -n $NS logs job/loadgen > "$out/load.csv"
kill $s1 $s2 2>/dev/null; wait 2>/dev/null
# сырые метрики каждого пода через apiserver-proxy (образ scratch: в нём нет curl)
for p in $(kubectl -n $NS get pods -l 'app in (notification-api,notification-worker)' -o name); do
  kubectl get --raw "/api/v1/namespaces/$NS/pods/${p#pod/}:8080/proxy/metrics" 2>/dev/null \
    | grep -vE '^(#|go_|process_|promhttp_)' > "$out/metrics_${p#pod/}.txt"
done
grep '^#' "$out/load.csv"
