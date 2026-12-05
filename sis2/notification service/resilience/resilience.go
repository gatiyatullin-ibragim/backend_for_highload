// Package resilience — паттерны отказоустойчивости SIS 4: circuit breaker, retry с
// экспоненциальной задержкой и джиттером. Bulkhead/load shedding живёт в gRPC-интерцепторе (server/).
package resilience

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// ErrOpen — breaker разомкнут: зависимость считается недоступной, вызов не делается вовсе.
var ErrOpen = errors.New("circuit breaker is open")

type State int

const (
	Closed State = iota
	HalfOpen
	Open
)

func (s State) String() string {
	return [...]string{"closed", "half-open", "open"}[s]
}

// Breaker — классический автомат closed → open → half-open → closed.
//
//   - closed: вызовы проходят, считаем подряд идущие ошибки; threshold ошибок подряд → open;
//   - open: вызовы сразу получают ErrOpen (fail fast, зависимость не добиваем) в течение openFor;
//   - half-open: пропускаем один пробный вызов; успех → closed, ошибка → снова open.
type Breaker struct {
	Name      string
	threshold int
	openFor   time.Duration
	onChange  func(name string, s State)

	mu       sync.Mutex
	state    State
	failures int
	openedAt time.Time
	probing  bool
}

func NewBreaker(name string, threshold int, openFor time.Duration, onChange func(string, State)) *Breaker {
	if onChange == nil {
		onChange = func(string, State) {}
	}
	b := &Breaker{Name: name, threshold: threshold, openFor: openFor, onChange: onChange}
	onChange(name, Closed)
	return b
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Allow решает, можно ли делать вызов. Если nil — после вызова обязательно Done.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Open:
		if time.Since(b.openedAt) < b.openFor {
			return ErrOpen
		}
		b.set(HalfOpen)
		b.probing = true
		return nil
	case HalfOpen:
		if b.probing {
			return ErrOpen // пробный вызов уже идёт
		}
		b.probing = true
		return nil
	}
	return nil
}

// Done фиксирует результат вызова. failed=true только для отказов зависимости
// (таймаут, обрыв соединения), а не для бизнес-ошибок вроде NotFound.
func (b *Breaker) Done(failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == HalfOpen {
		b.probing = false
		if failed {
			b.trip()
		} else {
			b.failures = 0
			b.set(Closed)
		}
		return
	}
	if !failed {
		b.failures = 0
		return
	}
	b.failures++
	if b.state == Closed && b.failures >= b.threshold {
		b.trip()
	}
}

func (b *Breaker) trip() {
	b.openedAt = time.Now()
	b.failures = 0
	b.set(Open)
}

func (b *Breaker) set(s State) {
	if b.state != s {
		b.state = s
		b.onChange(b.Name, s)
	}
}

// Do — Allow + fn + Done. isFailure решает, считать ли ошибку отказом зависимости.
func (b *Breaker) Do(fn func() error, isFailure func(error) bool) error {
	if err := b.Allow(); err != nil {
		return err
	}
	err := fn()
	b.Done(err != nil && isFailure(err))
	return err
}

// Retry повторяет fn до attempts раз с задержкой base·2^i (не больше max) и полным джиттером
// (случайное значение 0..delay), чтобы реплики не повторяли синхронно («retry storm»).
// Не повторяет, если retryable(err)==false или вышел дедлайн контекста.
func Retry(ctx context.Context, attempts int, base, max time.Duration, retryable func(error) bool, fn func() error) error {
	var err error
	for i := 0; i < attempts; i++ {
		if err = fn(); err == nil || !retryable(err) || i == attempts-1 {
			return err
		}
		d := base << i
		if d > max || d <= 0 {
			d = max
		}
		d = time.Duration(rand.Int64N(int64(d) + 1))
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
	}
	return err
}
