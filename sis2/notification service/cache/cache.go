// Package cache — Redis перед PostgreSQL (SIS 4).
//
// Кэш необязателен для корректности: любая ошибка Redis (таймаут, обрыв, открытый breaker)
// превращается в промах, и запрос идёт в БД. Поэтому Redis не входит в readiness-проверку.
package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"notification-service/metrics"
	"notification-service/resilience"
)

type Cache struct {
	rdb     *redis.Client
	br      *resilience.Breaker
	timeout time.Duration
	// TTL: финальный статус больше не меняется — держим долго; "accepted" скоро сменится,
	// но worker перезаписывает ключ сам (write-through), так что короткий TTL — только страховка.
	ttlFinal, ttlPending, ttlIdem time.Duration
}

func New(addr string, timeout time.Duration) *Cache {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  timeout * 4,
		ReadTimeout:  timeout,
		WriteTimeout: timeout,
		PoolSize:     64,
		MaxRetries:   0, // ретраи кэша бессмысленны: дешевле сходить в БД
	})
	return &Cache{
		rdb:        rdb,
		br:         resilience.NewBreaker("redis", 5, 3*time.Second, metrics.OnBreakerChange),
		timeout:    timeout,
		ttlFinal:   10 * time.Minute,
		ttlPending: 30 * time.Second,
		ttlIdem:    24 * time.Hour,
	}
}

func isFailure(err error) bool { return err != nil && !errors.Is(err, redis.Nil) }

func (c *Cache) get(ctx context.Context, kind, key string) (string, bool) {
	if c == nil {
		return "", false
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var v string
	err := c.br.Do(func() (err error) { v, err = c.rdb.Get(ctx, key).Result(); return }, isFailure)
	switch {
	case err == nil:
		metrics.Cache.WithLabelValues(kind, "hit").Inc()
		return v, true
	case errors.Is(err, redis.Nil):
		metrics.Cache.WithLabelValues(kind, "miss").Inc()
	case errors.Is(err, resilience.ErrOpen):
		metrics.Cache.WithLabelValues(kind, "skipped").Inc()
	default:
		metrics.Cache.WithLabelValues(kind, "error").Inc()
		metrics.LogSampled("redis", "%s get: %v", kind, err)
	}
	return "", false
}

func (c *Cache) Status(ctx context.Context, id string) (string, bool) {
	return c.get(ctx, "status", "st:"+id)
}

func (c *Cache) Idem(ctx context.Context, key string) (string, bool) {
	return c.get(ctx, "idem", "idem:"+key)
}

func (c *Cache) ttl(status string) time.Duration {
	if status == "accepted" || status == "in_queue" {
		return c.ttlPending
	}
	return c.ttlFinal
}

// Put записывает статусы (и, если idemKey != "", ключ идемпотентности) одним pipeline —
// один round-trip до Redis. Ошибки игнорируются: кэш best-effort.
func (c *Cache) Put(ctx context.Context, idemKey, idemID string, statuses map[string]string) {
	if c == nil || (idemKey == "" && len(statuses) == 0) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_ = c.br.Do(func() error {
		_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			if idemKey != "" {
				p.Set(ctx, "idem:"+idemKey, idemID, c.ttlIdem)
			}
			for id, st := range statuses {
				p.Set(ctx, "st:"+id, st, c.ttl(st))
			}
			return nil
		})
		return err
	}, isFailure)
}

func (c *Cache) Close() {
	if c != nil {
		_ = c.rdb.Close()
	}
}
