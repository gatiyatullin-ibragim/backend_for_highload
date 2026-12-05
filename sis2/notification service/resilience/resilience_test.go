package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBreakerOpensAndRecovers(t *testing.T) {
	b := NewBreaker("t", 3, 50*time.Millisecond, nil)
	fail := errors.New("down")
	always := func(error) bool { return true }
	for i := 0; i < 3; i++ {
		_ = b.Do(func() error { return fail }, always)
	}
	if b.State() != Open {
		t.Fatalf("want open, got %v", b.State())
	}
	if err := b.Do(func() error { return nil }, always); !errors.Is(err, ErrOpen) {
		t.Fatalf("open breaker must fail fast, got %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	// half-open: одна проба; пока она идёт, остальные отклоняются
	if err := b.Allow(); err != nil {
		t.Fatalf("probe must pass: %v", err)
	}
	if err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("second call during probe must be rejected")
	}
	b.Done(false)
	if b.State() != Closed {
		t.Fatalf("want closed after successful probe, got %v", b.State())
	}
}

func TestBreakerIgnoresBusinessErrors(t *testing.T) {
	b := NewBreaker("t", 2, time.Second, nil)
	notFound := errors.New("not found")
	for i := 0; i < 10; i++ {
		_ = b.Do(func() error { return notFound }, func(err error) bool { return !errors.Is(err, notFound) })
	}
	if b.State() != Closed {
		t.Fatalf("business errors must not open the breaker")
	}
}

func TestRetry(t *testing.T) {
	n := 0
	err := Retry(context.Background(), 3, time.Millisecond, 5*time.Millisecond, func(error) bool { return true },
		func() error {
			n++
			if n < 3 {
				return errors.New("x")
			}
			return nil
		})
	if err != nil || n != 3 {
		t.Fatalf("want success on 3rd attempt, got n=%d err=%v", n, err)
	}
	n = 0
	perm := errors.New("permanent")
	_ = Retry(context.Background(), 5, time.Millisecond, time.Millisecond, func(e error) bool { return e != perm },
		func() error { n++; return perm })
	if n != 1 {
		t.Fatalf("non-retryable error must not be retried, n=%d", n)
	}
}
