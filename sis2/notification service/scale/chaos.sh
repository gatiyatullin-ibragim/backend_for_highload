#!/usr/bin/env bash
# Сценарий сбоев (запускается параллельно с run_load.sh): scale/chaos.sh <имя прогона>
# Время — от старта нагрузки; каждое событие пишется в scale/results/R_resilience/faults.log.
set -u
cd "$(dirname "$0")/.."
NS=sis4; log=scale/results/${1:-R_resilience}/faults.log; mkdir -p "$(dirname $log)"; : > $log
T0=$(date +%s)
at() { while [ $(( $(date +%s) - T0 )) -lt $1 ]; do sleep 1; done; echo "t=$1 $(date +%T) $2" >> $log; }
at 30  "redis DOWN (scale 0)";          kubectl -n $NS scale deploy/redis --replicas=0 >/dev/null
at 90  "redis UP";                      kubectl -n $NS scale deploy/redis --replicas=1 >/dev/null
at 150 "kafka DOWN (scale 0)";          kubectl -n $NS scale statefulset/kafka --replicas=0 >/dev/null
at 210 "kafka UP (emptyDir: topics/offsets lost)"; kubectl -n $NS scale statefulset/kafka --replicas=1 >/dev/null
at 300 "provider outage: fail 100%";    kubectl -n $NS set env deploy/notification-worker PROVIDER_FAIL_PERMILLE=1000 >/dev/null
at 360 "provider recovered";            kubectl -n $NS set env deploy/notification-worker PROVIDER_FAIL_PERMILLE=10 >/dev/null
at 420 "api rolling restart";           kubectl -n $NS rollout restart deploy/notification-api >/dev/null
at 500 "pgbouncer pod killed";          kubectl -n $NS delete pod -l app=pgbouncer --wait=false >/dev/null
at 560 "end of faults"
