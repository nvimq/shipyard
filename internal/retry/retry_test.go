package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errTransient = errors.New("transient")

func isTransient(err error) bool { return errors.Is(err, errTransient) }

func TestDoRetriesTransientUntilSuccess(t *testing.T) {
	calls := 0
	var retries []int
	err := Do(context.Background(), Policy{Attempts: 5, Initial: time.Millisecond, Max: 4 * time.Millisecond}, isTransient,
		func(n int, _ time.Duration, _ error) { retries = append(retries, n) },
		func(context.Context) error {
			calls++
			if calls < 3 {
				return errTransient
			}
			return nil
		})
	if err != nil || calls != 3 || len(retries) != 2 {
		t.Fatalf("err=%v calls=%d retries=%v", err, calls, retries)
	}
}

func TestDoStopsOnPermanentError(t *testing.T) {
	calls := 0
	perm := errors.New("permanent")
	err := Do(context.Background(), Policy{Attempts: 5, Initial: time.Millisecond, Max: time.Millisecond}, isTransient, nil,
		func(context.Context) error { calls++; return perm })
	if !errors.Is(err, perm) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestDoExhaustsAttempts(t *testing.T) {
	calls := 0
	err := Do(context.Background(), Policy{Attempts: 3, Initial: time.Millisecond, Max: time.Millisecond}, isTransient, nil,
		func(context.Context) error { calls++; return errTransient })
	if !errors.Is(err, errTransient) || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestDoHonoursContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	start := time.Now()
	err := Do(ctx, Policy{Attempts: 10, Initial: time.Hour, Max: time.Hour}, isTransient,
		func(int, time.Duration, error) { cancel() },
		func(context.Context) error { calls++; return errTransient })
	if !errors.Is(err, errTransient) || calls != 1 || time.Since(start) > time.Second {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestBackoffBounds(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Max: time.Second}
	for n := 1; n <= 10; n++ {
		ceiling := min(p.Initial<<(n-1), p.Max)
		for range 100 {
			if d := p.Backoff(n); d < 0 || d >= ceiling {
				t.Fatalf("Backoff(%d) = %s, want [0, %s)", n, d, ceiling)
			}
		}
	}
	if (Policy{}).Backoff(1) != 0 {
		t.Fatal("zero policy should not sleep")
	}
}
