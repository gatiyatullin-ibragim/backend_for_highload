// Package metrics — Prometheus-метрики SIS 4 (/metrics на :8080). По ним строится анализ узких мест.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"notification-service/resilience"
)

var latencyBuckets = []float64{.0005, .001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2}

var (
	RPCDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rpc_duration_seconds", Help: "gRPC handler latency", Buckets: latencyBuckets,
	}, []string{"method", "code"})
	Inflight = promauto.NewGauge(prometheus.GaugeOpts{Name: "rpc_inflight", Help: "requests in flight"})
	Shed     = promauto.NewCounter(prometheus.CounterOpts{Name: "rpc_shed_total", Help: "requests rejected by bulkhead"})

	Cache = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cache_requests_total", Help: "redis cache lookups",
	}, []string{"kind", "result"}) // kind=status|idem, result=hit|miss|error|skipped

	DBDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "db_duration_seconds", Help: "store call latency", Buckets: latencyBuckets,
	}, []string{"op"})

	Produce = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_produce_total", Help: "kafka produce results",
	}, []string{"result"}) // ok|error|rejected

	BreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "breaker_state", Help: "0 closed, 1 half-open, 2 open",
	}, []string{"name"})
	BreakerTransitions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "breaker_transitions_total", Help: "breaker state changes",
	}, []string{"name", "to"})

	Worker = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_messages_total", Help: "worker results",
	}, []string{"result"}) // delivered|failed|dlq|stale
	WorkerBatch = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "worker_batch_seconds", Help: "time to process one poll batch", Buckets: latencyBuckets,
	})
	WorkerBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "worker_batch_records", Help: "records per poll", Buckets: []float64{1, 10, 50, 100, 250, 500, 1000},
	})
	ProviderDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "provider_duration_seconds", Help: "simulated provider call", Buckets: latencyBuckets,
	})
	EndToEnd = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "notification_e2e_seconds", Help: "created_at -> final status written",
		Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120, 300},
	})
	Republished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "reconciler_republished_total", Help: "stuck notifications re-sent to kafka",
	})
)

// OnBreakerChange — колбэк для resilience.NewBreaker.
func OnBreakerChange(name string, s resilience.State) {
	BreakerState.WithLabelValues(name).Set(float64(s))
	BreakerTransitions.WithLabelValues(name, s.String()).Inc()
}
