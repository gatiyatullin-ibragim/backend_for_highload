# SIS #4: Scale-out and resilience (Notification Service)

Builds on SIS #2 (gRPC API), SIS #3 (PostgreSQL schema v2w, PgBouncer). This SIS adds a **Redis cache**, **asynchronous delivery through Kafka**, **resilience patterns**, deploys everything to **Kubernetes with horizontal autoscaling**, load-tests it and analyses the bottlenecks. Every number below comes from `results/<run>/` (raw per-second CSV from the load generator plus 5-second samples of HPA, pod CPU, PostgreSQL, PgBouncer and Kafka lag). Charts: `python3 scale/make_charts.py`.

## 1. What was built

```
            gRPC (HTTP/2)             ┌──────────── Redis ─────────────┐
 loadgen ──────────────────► API pods │ st:<id> status (cache-aside +  │
 (Job)   headless svc +      (HPA 2–8)│ write-through), idem:<key>      │
         round_robin                  └────────────────────────────────┘
                               │  INSERT (one statement)        ▲ write-through
                               ▼                                 │
                          PgBouncer ──► PostgreSQL 17 (v2w)      │
                               ▲                                 │
                               │ batch UPDATE status        ┌────┴─────┐
   API ── async publish ──► Kafka `notifications` ────────► │ workers  │──► provider (simulated:
                             (12 partitions)                │ KEDA 1–12│     20 ms, 1 % errors)
                             `notifications.dlq` ◄── failed │          │
                                                            └──────────┘
```

* **Write path** `SendNotification`: Redis idempotency lookup → PostgreSQL insert with status `accepted` (source of truth) → Redis write-through → **async** publish to Kafka (the call does not wait for the broker ack) → response.
* **Read path** `GetStatus`: Redis → on miss PostgreSQL (singleflight collapses concurrent misses for the same id) → fill cache.
* **Worker**: Kafka consumer group → provider call → one batched `UPDATE` per poll (`unnest` arrays, one commit instead of N) → Redis → commit offset (at-least-once). Permanently failed → DLQ + status `failed`.
* **Reconciler** (in the worker, simplified transactional outbox): rows still `accepted` after `RECONCILE_AFTER` (the event never reached Kafka: broker down, breaker open, pod died before flush) are re-published. A shared watermark in `reconciler_state` plus an advisory xact-lock guarantee that one replica works at a time and each row is re-sent once.

### Resilience patterns and where they are

| pattern | where | behaviour |
|---|---|---|
| Timeouts per dependency | `server/main.go` `db()`, `cache.New`, `kgo.RecordDeliveryTimeout` | DB 500 ms, Redis 50 ms, Kafka 5 s, request default 1 s |
| Circuit breaker | `resilience/resilience.go`; instances `postgres`, `redis`, `kafka`, `provider` | closed → open after N consecutive failures → half-open single probe; business errors (`NotFound`) don't count |
| Retry + exponential backoff + full jitter | `resilience.Retry` | DB insert (safe thanks to the idempotency key), provider call (3×), DLQ publish, status update |
| Graceful degradation | `cache/` | any Redis error = cache miss → PostgreSQL; Kafka failure → request still succeeds, reconciler repairs |
| Bulkhead / load shedding | gRPC interceptor `guard()` | ≤ 512 in-flight per pod, extra requests get `RESOURCE_EXHAUSTED` at once |
| Backpressure | worker | while the provider breaker is open messages wait (Kafka keeps the lag) instead of burning retries |
| Idempotent consumer | `UPDATE … WHERE status = 1` | duplicate event = no-op (`worker_messages_total{result="stale"}`) |
| DLQ | `notifications.dlq` | after retries are exhausted |
| Health / graceful shutdown | `/healthz`, `/readyz`, SIGTERM → unready → drain 5 s → `GracefulStop` → flush producer; PDB `minAvailable: 1` | |
| Watchdog | worker exits if the consumer receives only errors for 60 s (restart = fresh metadata) | |

### Kubernetes (`k8s/`)

| component | replicas / scaling | resources (req / limit) |
|---|---|---|
| `notification-api` | **HPA** CPU 60 %, 2–8, scale-up 100 %/15 s, scale-down 1 pod/30 s | 250m / 500m CPU, `GOMAXPROCS=1` |
| `notification-worker` | **KEDA** Kafka lag, threshold 2 000/replica, 1–12 (= partitions) | 200m / 500m |
| PostgreSQL 17 | StatefulSet 1 | 1 / 2 CPU → 2 / 4 CPU after run F |
| PgBouncer | 1, transaction pooling, pool 16 → 32 after run G | 250m / 1 CPU |
| Redis 7.4 | 1, no persistence, `allkeys-lru` 200 MB | 250m / 1 CPU |
| Kafka 3.9 (KRaft) | 1 broker, 12 partitions | 0.5 / 2 CPU |

Two Services for the API: `notification-api` (ClusterIP, L4) and `notification-api-headless` (client-side gRPC load balancing). Why both exist is finding §4.1.

## 2. Test setup

* **Cluster**: kind (Kubernetes 1.34) in Docker Desktop, one node, 10 vCPU / 7.7 GB. metrics-server (15 s resolution), KEDA 2.18.
* **Load generator** `cmd/loadgen`, a Job inside the cluster: **open loop**, the request rate is fixed and latency is measured from the *planned* send time, so queueing is visible (no coordinated omission, unlike the closed-loop SIS 2 test). Mix **40 % SendNotification / 60 % GetStatus** (status of a random one of the last 50 000 created ids), 2 % repeated idempotency keys, 200 000 users, 2 s deadline. Step profile 60 s per step, 1 000 → 14 000 RPS.
* **Success** = OK (or NotFound). Errors reported by gRPC code: `UNAVAILABLE` (breaker open), `RESOURCE_EXHAUSTED` (bulkhead), `DEADLINE_EXCEEDED`.
* **Sampling** every ~5 s (`scale/run_load.sh`): HPA replicas, `kubectl top`, `pg_stat_activity` wait events, `pg_stat_database`, PgBouncer `SHOW POOLS`, Redis ops/s, Kafka consumer-group lag, number of rows still `accepted`.

## 3. Results

![capacity](charts/capacity.png)

Success rate / successful RPS / **p99 of SendNotification (ms)** per step (full: `results/*/load.csv`):

| run | what changed | 6 000 | 8 000 | 10 000 | 12 000 | 14 000 |
|---|---|---|---|---|---|---|
| A | 2 API pods fixed (1 CPU limit), no HPA | (5 000: 100 %, p99 30) | – | – | – | – |
| A1 | **1** API pod (1 CPU) | 100 %, 8.1 | 99.9 %, 138 | 99.9 %, 79 | 99.95 %, 99 | – |
| B | HPA, API 0.5 CPU, ClusterIP + 4 long-lived conns | 100 %, 50 | 95.2 % | 85.9 % / 8.6 k | – | – |
| C | B + headless Service + `round_robin` + `MaxConnectionAge 30s` | 100 %, 56 | 100 %, 113 | 84.7 % / 8.5 k | 76.6 % / 9.2 k | 69.7 % / 9.8 k |
| D | C + `SET LOCAL synchronous_commit=off` + KEDA (confounded, see §4.2) | 100 %, 14 | 89.9 % | 76.9 % | 73.8 % | 53.4 % |
| E | C + **one-statement insert** + KEDA | 100 %, 12 | 99.99 %, 340 | 86.1 % / 8.6 k | 78.0 % / 9.4 k | 63.8 % / 8.9 k |
| E2 | E + `synchronous_commit=off` (whole DB) | 100 %, 16 | 98.1 %, 56 | 85.9 % / 8.6 k | 77.6 % / 9.3 k | 68.5 % / 9.6 k |
| F | E + **PostgreSQL 4 CPU** | 100 %, 185 | 100 %, 300 | **99.97 %, 330** | 83.5 % / 10.0 k | 75.0 % / 10.5 k |
| G | F + **PgBouncer pool 32** | 100 %, 273 | 100 %, 268 | 60.7 % ⚠ | 82.0 % | **99.9 % / 14.0 k** |
| G′ | G repeated | – | 100 %, 293 | 99.7 %, 356 | 88.4 % / 10.6 k | 43.1 % ⚠ (16 k: 86.7 % / 13.9 k) |

**Capacity of the final configuration (F/G):**
* **≈ 10 000 RPS sustained at ≥ 99.7 % success** (≈ 4 000 writes/s + 6 000 reads/s), up from ≈ 8 000 (C/E). p99 at that load ≈ 330 ms: throughput, not latency, SLO.
* With a latency SLO of **p99 < 100 ms the capacity is ≈ 6 000 RPS** (C/E: p99 12–56 ms at 6 000).
* Above 10 000 RPS the system is **metastable**: G reached 14 000 RPS at 99.9 % in one run and fell to 43 % at the same step in the repeat (§4.5).
* Reads are cheap: Redis served **≈ 99 % of GetStatus** (write-through means the status of a fresh notification is always cached), at ≈ 200–250m CPU for 20–35 k ops/s. Redis was never a bottleneck.

## 4. Bottleneck analysis, in the order they were found

Each bottleneck was found from a measurement, fixed, and re-measured; fixing one exposes the next.

### 4.1 Scale-out that does nothing: L4 balancing of gRPC (B → C)

HPA reacted correctly in B (2 → 4 → 6 pods), yet errors appeared at 8 000 RPS and reached 14 % at 10 000. Requests per pod at the end of B:

| pod | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---|---|---|---|---|---|
| requests | 1 395 762 | 464 240 | 0 | 0 | 0 | 0 |
| CPU | 501m (limit) | 457m | 1m | 1m | 1m | 1m |

gRPC keeps one HTTP/2 connection forever, and a ClusterIP Service balances **connections**, not requests. The four new pods got no traffic; the two old ones were throttled at their limit. The two pods were also unbalanced 3:1, because 3 of the 4 client connections landed on the same pod. HPA saw *average* CPU ≈ 60 % (two pods at 100 %, four at 0 %) and stopped scaling. **The autoscaler metric looked healthy while the service was failing.**

Fix (C): headless Service (DNS returns all pod IPs) + gRPC client `round_robin` (balances per request) + server `MaxConnectionAge=30s` (clients reconnect and re-resolve DNS, so new pods enter rotation within ≤ 30 s). Result: requests spread evenly (377 k–501 k per pod over 8 pods) and 8 000 RPS went from 95.2 % to **100 %**. Alternative in production: an L7 proxy/service mesh (Envoy, Linkerd) that balances HTTP/2 streams.

### 4.2 The worker never scales on CPU; lag scaling flaps (C → D → E)

The worker is I/O-bound: it waits for the provider (20 ms). By Little's law one pod delivers at most concurrency / latency = 64 / 0.02 s ≈ **3 200 msg/s**, while using only ≈ 40–50m CPU. In C the CPU-based HPA stayed at **1 replica (CPU 15–23 % of request) while the Kafka lag grew to 235 000** messages (≈ 2 minutes of delivery delay).

Fix: **KEDA** scales on consumer-group lag (`lagThreshold 2000`, max 12 = partitions). First attempt (D) flapped **12 → 1 → 12 every ~2 minutes**. Lag is a *stock*, not a *flow*: 12 workers empty the queue, the lag reads ≈ 0, KEDA drops to 1 replica (default scale-down = 100 % per 15 s), the lag builds again. Fix: slow scale-down (stabilization 180 s, −1 pod per 30 s). In E the worker count follows the load (1 → 2 → 4 → … → 12) and the queue drains after each step.

Side effect seen in D: the backlog was older than `RECONCILE_AFTER = 2 min`, so the reconciler re-published events that were merely waiting in the queue (duplicates, extra load). `RECONCILE_AFTER` must exceed the maximum acceptable lag (now 10 min).

Run D also switched the insert to `SET LOCAL synchronous_commit=off`. Its API result is **confounded** (12 workers started hammering the same DB at the same time) and is not used for conclusions.

### 4.3 The write path: round trips, then fsync, then pool × CPU (C → E → E2 → F → G)

With the API balanced, the ceiling was ≈ 8 500 successful RPS (≈ 3 500–4 000 inserts/s). API pods sat at ≈ 250m of their 500m limit, with **0 % CFS-throttled periods** (cadvisor). They were not the limit; they were waiting.

1. **Round trips (C).** `pg_stat_activity` showed most PgBouncer server connections `idle in transaction` / `ClientRead`: PostgreSQL waiting for the *next statement* from the app. The SIS 3 insert was `BEGIN; INSERT key; INSERT row; COMMIT` = 4–5 round trips, each holding one of only 16 pooled connections. Fix (E): **one data-modifying CTE** (`WITH k AS (INSERT … ON CONFLICT DO NOTHING RETURNING …) INSERT … SELECT FROM k`) = one round trip, atomic. `idle in transaction` disappeared and the top wait became `IO:WalSync` / `LWLock:WALWrite`. The ceiling did **not** move (8 000: 99.99 %, 10 000: 86 %), so round trips were real waste but not the binding limit.
2. **fsync (E2).** `synchronous_commit=off` for the whole DB removed `WalSync` completely, and the ceiling was still ≈ 8 600 RPS. **Negative result: commit fsync was a symptom, not the cause.** The setting was reverted (it may lose ≈ 600 ms of acknowledged notifications on a crash).
3. **Pool saturation + PostgreSQL CPU (probe at 10 k, then F).** PgBouncer `SHOW POOLS` during the overload: `sv_active = 16/16`, **up to 112 clients waiting, oldest wait up to 901 ms**. PostgreSQL ran at 1.4–1.7 CPU of its 2-CPU limit with **8 % of CFS periods throttled**. Each throttle window stalls all 16 sessions at once, the queue in PgBouncer grows, and requests exceed the 500 ms DB timeout. In-place resize to **4 CPU (F)** moved the knee: **10 000 RPS 86 % → 99.97 %**, peak 9.3 k → 10.5 k RPS.
4. **Pool size (G).** With CPU available, 16 connections still capped the concurrency of commits (PostgreSQL group commit can batch only what is concurrently waiting). Pool 32 gave the best peak, **14 000 RPS at 99.9 %**, but not reliably (§4.5).

### 4.4 Why one pod beat eight: concurrency amplification and data growth

A1 (a *single* 1-CPU API pod) handled 12 000 RPS at 99.95 %, while 8 pods in C–E failed at 10 000. Two measured differences:

* **Concurrency.** One pod admits ≤ 512 requests in flight (bulkhead) through 16 pgx connections, so the queue sits *inside the pod* and is cheap. Eight pods admit 8 × 512 in flight through 8 × 16 = 128 client connections fighting for 16 server connections. Scaling out the stateless tier **multiplies the concurrency hitting the one shared database**: the queue moves into PgBouncer, waits exceed the DB timeout, breakers open. The bulkhead is per pod; what the database needs is a **global** concurrency budget (≈ pool size) and admission control in front of it.
* **Data growth.** The runs were made one after another on the same database (no reset): `idempotency_keys` reached **10 M rows, its PK index 642 MB vs `shared_buffers` 256 MB**. Random text keys hit random index pages, so the buffer cache miss rate rose from **0.02 % (A1) to 0.56 % (C) and 1.12 % (G′)**, i.e. 50× more disk reads per transaction. Later runs (F, G) therefore ran on a *harder* database than C; their improvement is if anything understated. Fix in production: time-ordered keys (UUIDv7) + daily partitions of `idempotency_keys` with a 24 h TTL (`DROP PARTITION`, as in SIS 3), so the hot part stays in RAM.

### 4.5 Overload behaviour: breakers turn saturation into a sawtooth

Above the knee the metrics oscillate with a period of a few seconds: PgBouncer `cl_waiting` 0 ↔ 112, Redis ops 3.7 k ↔ 35 k, `breaker_transitions_total{postgres,to=open}` = 168–184 per run, `{redis,to=open}` ≈ 200. The chain:

1. the DB queue grows → DB calls hit the 500 ms timeout;
2. requests hold their slots longer → go-redis pool waits exceed the 50 ms Redis timeout (Redis itself idle at ≈ 200m CPU) → the **Redis breaker opens** → status reads fall through to PostgreSQL (`cache_requests_total{result="skipped"}` = 489 k in E2) → more DB load;
3. the **PostgreSQL breaker opens** on every pod at nearly the same moment → `UNAVAILABLE` for 2 s → load on the DB drops to ~0 → probes succeed → all pods close together → the herd returns.

The breaker protects the database (fail fast instead of unbounded queues, every run stayed responsive), but synchronized consecutive-failure breakers are a poor **overload** controller. This is why results above 10 000 RPS differ so much between repeats (G 10 k: 60.7 %, G′ 10 k: 99.7 %; G 14 k: 99.9 %, G′ 14 k: 43.1 %): the system has a good and a bad steady state, a *metastable failure*. The cache fall-through in step 2 is the textbook amplifier, because the cache fails exactly when the database is weakest.

Improvements (not implemented, ranked): (1) adaptive concurrency limit / token bucket on DB calls, sized to the pool (e.g. gradient/AIMD limiter) instead of relying on the breaker; (2) on Redis failure serve `GetStatus` with a short-TTL local cache or reject, never fall through unbounded; (3) jittered breaker open time; (4) scale the API on a request-rate or latency metric, because CPU stays low while pods wait on the DB.

### 4.6 What was *not* the bottleneck

| component | peak observed | headroom |
|---|---|---|
| API pods (after §4.1) | ≈ 250m of 500m, 0 % throttled | CPU-light: gRPC + protobuf ≈ 0.08 ms CPU per request |
| Redis | 20–35 k ops/s at ≈ 250m | > 4× |
| Kafka | ≈ 300m at 4 k msg/s in + reconciler | > 5× |
| Node | ≈ 6 of 10 vCPU | the loadgen needed ≈ 1.2 CPU at 14 k RPS |

## 5. Resilience: fault injection under load

3 000 RPS constant (well below the knee), faults injected by `scale/chaos.sh` at fixed times. Run R found three defects; they were fixed and the same scenario was repeated (R2), which found two more. A separate run (R3) isolates the provider outage.

![resilience](charts/resilience.png)

| fault (60 s unless noted) | R: client success | R: async side | R2 (fixed): client success | R2: async side |
|---|---|---|---|---|
| **Redis down** (scale 0) | 100 %, p99 ≤ 200 ms | – | 100 % except one 10 s window 88.3 % (3 284 `UNAVAILABLE`: all reads fell through to PostgreSQL → DB breaker burst) | – |
| **Kafka down** (scale 0, emptyDir → topic recreated) | **100 %** (async publish, Kafka breaker) | **delivery never resumed**: consumers stuck on old TopicId, 447 k rows left `accepted` | **100 %** | delivery resumed when the broker was back; 632 k stuck rows re-published once and drained at ≈ 10 k/s. But the broker came back after **≈ 8 min** instead of seconds: `kafka-0` was *Pending, Insufficient cpu* (defect 4) |
| **Provider outage** (100 % errors) | 100 % | not exercised (delivery already stalled) | 100 % | not exercised either, see R3 below |
| **API rolling restart** under load | **100 %**, 0 errors | – | **100 %**, 0 errors | – |
| **PgBouncer pod killed** (dies after its 30 s grace period, hence the drop at ≈ 535 s on the chart) | **0 % until the end of the run (2 min)** | – | **100 %**, 0 errors | – |
| whole run (1.98 M requests) | **81.0 %** | | **99.82 %** | |

**R3: provider outage alone** (2 000 RPS, provider returns 100 % errors for 60 s, `results/R3_provider_outage`):

* clients: **99.36 %** success. The only errors (2 813 `UNAVAILABLE` in 3 s) came at t≈202, *after* the outage, when 12 workers drained the backlog and their batch `UPDATE`s competed with the API for the same database (the shared-DB effect of §4.4);
* the provider breaker opened within the first wave of calls, so messages **waited** (backpressure: Kafka lag grew to 97 k) instead of burning retries. **0 notifications ended `failed`, 0 went to the DLQ**, and all 186 611 were delivered after recovery. The lag kept growing ≈ 80 s past recovery because changing the env var restarts every worker (rolling update + group rebalance);
* KEDA scaled the workers 6 → 12 on the lag.

Defects found by R and fixed:

1. **Readiness tied to a shared dependency caused a total outage.** `/readyz` pinged the DB. Killing the PgBouncer pod (it was back in ~5 s) made **all** API pods unready at once, the headless DNS became empty, and the gRPC client stayed without addresses: **0 % success for the remaining 2 minutes of the run**. A 5-second dependency blip became a full outage. Fix: readiness reflects only the pod's own state (started, not draining). A DB outage is handled by the breaker (fast `UNAVAILABLE`), so pods stay in rotation and recover the moment the DB returns.
2. **Consumer silently stuck after the topic was recreated.** Kafka ran on emptyDir, so after its restart the topic got a new TopicId and the long-lived consumers looped on `UNKNOWN_TOPIC_ID` without consuming. The lag tools showed `-` (no committed offset), which my sampler and KEDA read as **0**, while **447 000** notifications piled up in `accepted`. Fix: a watchdog (only errors for 60 s → exit → restart with fresh metadata); the sampler counts uncommitted partitions as lag. In R2 the watchdog fired twice and the group re-formed as soon as the broker accepted connections.
3. **Reconciler amplification.** With the consumer stuck, the reconciler re-published the *same* stuck rows every 15 s, ≈ 2.3 M messages per partition in total. Fix: a watermark (`reconciler_state`, shared by all replicas under the advisory lock), so each row is re-sent once, with a full rescan every 30 min. After the fixes the 447 k (and in R2 632 k) stuck rows were re-published once and delivered, and the table drained to 0.

Defects found by R2:

4. **Autoscalers starved the stateful tier.** While Kafka was scaled to 0 its CPU request was free. KEDA had scaled the workers to 11–12 (its scaler errors while the broker is down), HPA kept 8 API pods, and the loadgen held 2 CPU. The returning `kafka-0` stayed **Pending (`Insufficient cpu`) for ≈ 8 minutes**, until the loadgen finished. Client requests were unaffected (async publish), but delivery stopped for 8 minutes. Fix: `PriorityClass sis4-stateful` (`k8s/05-priority.yaml`) on PostgreSQL, PgBouncer, Redis and Kafka, so the scheduler preempts stateless pods instead of leaving the broker unscheduled. Also: cap total autoscaled requests (`ResourceQuota`) and give KEDA a `fallback` replica count for scaler errors. *Fixed in the manifests, not re-tested*: applying it restarts the emptyDir PostgreSQL.
5. **Watermark moved before the publish succeeded.** After R2, 346 009 rows stayed `accepted`: the reconciler had committed its watermark past rows whose publish then failed (broker still unreachable), so they would wait for the 30-minute full rescan. Fix: the publish runs inside the reconciler's transaction and the watermark moves only after the publish succeeds; the first pass after a worker starts is a full rescan. Verified: after redeploy the 346 k rows were re-published and the table reached 0 in ≈ 90 s.

## 6. Trade-offs of the chosen design

* **Async publish + reconciler instead of a synchronous Kafka write**: response time does not depend on Kafka, and Kafka can be down with zero client errors (R/R2). Cost: delivery is at-least-once, delayed by up to `RECONCILE_AFTER` when Kafka was down, and duplicates are possible (consumer is idempotent on status; the provider call itself may repeat). A full transactional outbox (separate outbox table + CDC/Debezium) gives exactly-once publish, at the cost of one more write per request.
* **DB as source of truth for every Send**: simple and consistent, but it is *the* bottleneck (§4.3). The next architectural step is to accept the write into Kafka only (acks=all, idempotency via Redis `SET NX` + a unique constraint) and let workers **batch-insert** 500 rows per commit; that removes per-request commits entirely. This is how SIS #1 sizes the production system (Cassandra for the inbox).
* **Partial index `WHERE status = 1`** for the reconciler: tiny (only in-flight rows), but `status` in an index predicate makes every status `UPDATE` non-HOT (SIS 3 §6 measured that cost for `is_read`).
* **Write-through cache** makes read-your-writes free (no replica-lag window, cf. SIS 3 §8) and gave ≈ 99 % hit rate. When Redis is down the reads go to PostgreSQL. At 3 000 RPS that is fine (R/R2: 100 % success); above ≈ 8 000 RPS it overloads the DB (§4.5).

## 7. Limits of this evidence

* **One node.** All components share 10 vCPU of a Docker Desktop VM with the load generator; absolute numbers are small, ratios and mechanisms are what transfer. Single broker, single PostgreSQL, no replicas: HA of the stateful tier is out of scope (SIS 3 covers the replica).
* **No reset between runs**: the database grew from 0 to ≈ 10 M notifications during the experiments (§4.4), so later runs ran on a harder dataset.
* **One run per configuration**, except G (repeated). Above ≈ 10 000 RPS repeats differ by tens of percent (§4.5); below it repeats agreed within ±1 %.
* The provider is simulated (20 ms ± 50 %, 1 % transient errors).
* Stateful pods use emptyDir: restarting Kafka loses topics (this was used deliberately in §5, but production needs PVCs).

## 8. Reproduce

```bash
kind create cluster --name sis4                      # + metrics-server, optional KEDA (see README)
docker build -t notification-service:sis4 . && kind load docker-image --name sis4 notification-service:sis4
k8s/deploy.sh
scale/reset.sh                                        # between runs: 2 API pods, lag 0
scale/run_load.sh C_hpa_balanced -target dns:///notification-api-headless:50051 -lb round_robin \
  -conns 4 -stages 60s:1000,60s:2000,60s:4000,60s:6000,60s:8000,60s:10000,60s:12000,60s:14000
scale/chaos.sh R2 & scale/run_load.sh R2 -target dns:///notification-api-headless:50051 -lb round_robin -stages 660s:3000
python3 scale/make_charts.py
```

Variant switches used in the runs: B: `MAX_CONN_AGE=0` + `-target notification-api:50051 -lb pick_first`; D: `DB_CREATE_MODE=tx DB_ASYNC_COMMIT=1`; E2: `ALTER DATABASE notif SET synchronous_commit=off`; F: PostgreSQL `limits.cpu: 4`; G: PgBouncer `DEFAULT_POOL_SIZE=32`.
