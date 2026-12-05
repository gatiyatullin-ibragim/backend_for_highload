package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/cache"
	"notification-service/metrics"
	"notification-service/queue"
	"notification-service/resilience"
	"notification-service/store"
)

// MODE=worker — асинхронная часть SIS 4.
//
// Читает топик `notifications` (consumer group), «доставляет» уведомление внешнему провайдеру
// (push/email/sms; здесь — имитация с задержкой и долей сбоев), пачкой пишет финальный статус
// в PostgreSQL, обновляет кэш и только после этого коммитит offset (at-least-once).
// Окончательно неуспешные события уходят в DLQ `notifications.dlq` со статусом failed.

var errTransient = errors.New("provider: transient error")

// provider — имитация внешнего API доставки. PROVIDER_LATENCY и PROVIDER_FAIL_RATE задают
// задержку и долю сбоев; на сбоях провайдера проверяются retry, breaker и DLQ.
type provider struct {
	latency  time.Duration
	failRate float64
	br       *resilience.Breaker
}

func (p *provider) send(ctx context.Context, _ queue.Event) error {
	start := time.Now()
	defer func() { metrics.ProviderDuration.Observe(time.Since(start).Seconds()) }()
	d := time.Duration(float64(p.latency) * (0.5 + rand.Float64())) // ±50 %
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
	}
	if rand.Float64() < p.failRate {
		return errTransient
	}
	return nil
}

type worker struct {
	st      store.Store
	cache   *cache.Cache
	prod    *queue.Producer
	prov    *provider
	conc    int
	retries int
}

// deliver: retry с джиттером поверх breaker-а. Пока breaker провайдера открыт, сообщение
// не считается упавшим — ждём (backpressure: worker не сжигает попытки на заведомо мёртвом провайдере,
// а Kafka копит лаг). Попытки тратятся только на реальные ошибки провайдера.
func (w *worker) deliver(ctx context.Context, ev queue.Event) error {
	for {
		err := resilience.Retry(ctx, w.retries, 20*time.Millisecond, 500*time.Millisecond,
			func(err error) bool { return errors.Is(err, errTransient) },
			func() error {
				return w.prov.br.Do(func() error {
					cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					return w.prov.send(cctx, ev)
				}, func(err error) bool { return err != nil })
			})
		if !errors.Is(err, resilience.ErrOpen) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (w *worker) process(ctx context.Context, recs []*kgo.Record) error {
	start := time.Now()
	metrics.WorkerBatchSize.Observe(float64(len(recs)))
	type result struct {
		ev  queue.Event
		err error
	}
	results := make([]result, len(recs))
	sem := make(chan struct{}, w.conc)
	var wg sync.WaitGroup
	for i, r := range recs {
		if err := json.Unmarshal(r.Value, &results[i].ev); err != nil {
			results[i].err = err
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer func() { <-sem; wg.Done() }()
			results[i].err = w.deliver(ctx, results[i].ev)
		}(i)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err() // shutdown посреди пачки: offset не коммитим, пачку дочитает другой под
	}

	ups := make([]store.StatusUpdate, 0, len(results))
	statuses := make(map[string]string, len(results))
	var dlq []queue.Event
	for _, r := range results {
		st := "delivered"
		if r.err != nil {
			st = "failed"
			r.ev.Error = r.err.Error()
			dlq = append(dlq, r.ev)
		}
		if r.ev.ID != "" {
			ups = append(ups, store.StatusUpdate{ID: r.ev.ID, Status: st})
			statuses[r.ev.ID] = st
		}
		metrics.Worker.WithLabelValues(st).Inc()
	}
	if len(dlq) > 0 {
		if err := resilience.Retry(ctx, 5, 100*time.Millisecond, 2*time.Second, func(error) bool { return true },
			func() error { return w.prod.PublishSync(ctx, queue.DLQTopic, dlq) }); err != nil {
			return err
		}
		metrics.Worker.WithLabelValues("dlq").Add(float64(len(dlq)))
	}
	// Статус обязан попасть в БД до коммита offset-а: ретраим долго (БД могла перезапускаться).
	var n int64
	err := resilience.Retry(ctx, 10, 100*time.Millisecond, 3*time.Second, func(error) bool { return true },
		func() (err error) {
			cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			n, err = w.st.UpdateStatuses(cctx, ups)
			return err
		})
	if err != nil {
		return err
	}
	if stale := int64(len(ups)) - n; stale > 0 {
		metrics.Worker.WithLabelValues("stale").Add(float64(stale)) // дубль события: уже было финальным
	}
	w.cache.Put(ctx, "", "", statuses)
	for _, r := range results {
		if !r.ev.CreatedAt.IsZero() {
			metrics.EndToEnd.Observe(time.Since(r.ev.CreatedAt).Seconds())
		}
	}
	metrics.WorkerBatch.Observe(time.Since(start).Seconds())
	return nil
}

// reconcile — «outbox relay»: уведомления, оставшиеся в accepted дольше RECONCILE_AFTER
// (API не смог опубликовать событие: Kafka лежала, breaker открыт, под упал до flush),
// заново отправляются в Kafka. Повтор безопасен: UPDATE ... WHERE status = 1.
//
// Водяной знак (reconciler_state в БД, общий для всех реплик): каждую строку пересылаем один раз.
// Прогон R: без него при сломанном consumer-е одни и те же 447k строк пересылались каждые 15 с —
// миллионы дублей в топике. Полный пересмотр (знак сбрасывается) — раз в fullEvery.
func (w *worker) reconcile(ctx context.Context, every, after, fullEvery time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lastFull time.Time // первый проход после старта — полный
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		full := time.Since(lastFull) > fullEvery
		if full {
			lastFull = time.Now()
		}
		for { // пачками, пока есть
			cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			n, err := w.st.Reconcile(cctx, after, full, 1000, func(pend []store.Pending) error {
				evs := make([]queue.Event, len(pend))
				for i, p := range pend {
					evs[i] = queue.Event{ID: p.ID, UserID: p.UserID, Channel: p.Channel, TemplateID: p.TemplateID,
						Payload: p.Payload, CreatedAt: p.CreatedAt, Attempt: 1}
				}
				return w.prod.PublishSync(cctx, queue.Topic, evs)
			})
			cancel()
			if err != nil {
				metrics.LogSampled("reconciler", "%v", err)
				break
			}
			full = false
			if n > 0 {
				metrics.Republished.Add(float64(n))
				log.Printf("[reconciler] republished %d stuck notifications", n)
			}
			if n < 1000 {
				break
			}
		}
	}
}

func runWorker() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		log.Fatal("worker needs KAFKA_BROKERS")
	}
	st := openStore()
	defer st.Close()
	prod, err := queue.NewProducer(brokers)
	if err != nil {
		log.Fatalf("kafka producer: %v", err)
	}
	cl, err := queue.NewConsumer(brokers, env("KAFKA_GROUP", "notif-workers"), envInt("MAX_POLL", 500))
	if err != nil {
		log.Fatalf("kafka consumer: %v", err)
	}
	w := &worker{
		st:   st,
		prod: prod,
		prov: &provider{
			latency:  envDur("PROVIDER_LATENCY", 20*time.Millisecond),
			failRate: float64(envInt("PROVIDER_FAIL_PERMILLE", 10)) / 1000,
			br:       resilience.NewBreaker("provider", envInt("PROVIDER_BREAKER_THRESHOLD", 50), 5*time.Second, metrics.OnBreakerChange),
		},
		conc:    envInt("WORKER_CONCURRENCY", 64),
		retries: envInt("PROVIDER_RETRIES", 3),
	}
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		w.cache = cache.New(addr, envDur("REDIS_TIMEOUT", 50*time.Millisecond))
		defer w.cache.Close()
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	go func() { log.Println(http.ListenAndServe(":8080", mux)) }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go w.reconcile(ctx, envDur("RECONCILE_EVERY", 30*time.Second), envDur("RECONCILE_AFTER", 2*time.Minute),
		envDur("RECONCILE_FULL_EVERY", 30*time.Minute))

	maxPoll := envInt("MAX_POLL", 500)
	// Watchdog: если consumer только получает ошибки дольше STUCK_AFTER, выходим — k8s перезапустит
	// контейнер с чистыми метаданными. Прогон R: после пересоздания топика (новый TopicId) клиент
	// бесконечно получал UNKNOWN_TOPIC_ID и не читал ничего, оставаясь «живым».
	stuckAfter := envDur("STUCK_AFTER", 60*time.Second)
	lastOK := time.Now()
	log.Printf("worker started: provider latency=%v fail=%.3f concurrency=%d", w.prov.latency, w.prov.failRate, w.conc)
	for {
		fetches := cl.PollRecords(ctx, maxPoll)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		errs := 0
		fetches.EachError(func(t string, p int32, err error) {
			errs++
			metrics.LogSampled("consumer", "%s/%d: %v", t, p, err)
		})
		if errs == 0 {
			lastOK = time.Now()
		} else if time.Since(lastOK) > stuckAfter {
			log.Printf("[consumer] only errors for %v, exiting to get restarted", time.Since(lastOK).Round(time.Second))
			cl.Close()
			os.Exit(1)
		}
		recs := fetches.Records()
		if len(recs) > 0 {
			if err := w.process(ctx, recs); err != nil {
				log.Printf("[worker] batch not committed: %v", err)
				cl.AllowRebalance()
				break // без коммита: при рестарте пачка будет прочитана снова
			}
			if err := cl.CommitRecords(ctx, recs...); err != nil {
				log.Printf("[worker] commit: %v", err)
			}
		}
		cl.AllowRebalance()
	}
	log.Println("worker shutting down")
	cl.Close() // выходим из группы сразу, партиции переедут к другим подам без ожидания session timeout
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	prod.Close(cctx)
	cancel()
}
