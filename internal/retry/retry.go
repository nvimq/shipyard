// Package retry runs an operation with exponential backoff and full jitter.
package retry

import (
	"context"
	"math/rand/v2"
	"time"
)

// Policy configures Do.
type Policy struct {
	// Attempts is the total number of calls, including the first (>= 1).
	Attempts int
	// Initial is the upper bound of the first backoff; it doubles every
	// retry and is capped at Max.
	Initial time.Duration
	Max     time.Duration
}

// Backoff returns the delay before retry number n (1-based) using "full
// jitter": a uniform random duration in [0, min(Max, Initial*2^(n-1))).
// Jitter spreads retries of many workers hitting the same broken API server
// so they do not come back in lockstep.
func (p Policy) Backoff(n int) time.Duration {
	ceiling := p.Initial
	for i := 1; i < n && ceiling < p.Max; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, p.Max)
	if ceiling <= 0 {
		return 0
	}
	return rand.N(ceiling) //nolint:gosec // jitter, not a secret
}

// Do calls fn until it succeeds, returns an error for which retryable is
// false, the attempts are exhausted, or ctx is done. onRetry (optional) is
// called before each sleep. The last error is returned.
func Do(ctx context.Context, p Policy, retryable func(error) bool, onRetry func(attempt int, delay time.Duration, err error), fn func(context.Context) error) error {
	attempts := max(p.Attempts, 1)
	var err error
	for n := 1; ; n++ {
		if err = fn(ctx); err == nil || !retryable(err) || n >= attempts {
			return err
		}
		delay := p.Backoff(n)
		if onRetry != nil {
			onRetry(n, delay, err)
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
	}
}
