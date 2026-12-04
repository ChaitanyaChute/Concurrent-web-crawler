package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

type Limiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func New(rate float64, burst int) (*Limiter, error) {
	if rate <= 0 || burst <= 0 {
		return nil, fmt.Errorf("rate and burst must be positive")
	}

	return &Limiter{
		rate:   rate,
		burst:  float64(burst),
		tokens: float64(burst),
		last:   time.Now(),
	}, nil
}

func (l *Limiter) refillLocked(now time.Time) {
	elapsed := now.Sub(l.last).Seconds()

	l.tokens = math.Min(
		l.burst,
		l.tokens+elapsed*l.rate,
	)

	l.last = now
}

func (l *Limiter) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	l.mu.Lock()

	now := time.Now()

	l.refillLocked(now)

	l.tokens--

	var wait time.Duration

	if l.tokens < 0 {
		seconds := -l.tokens / l.rate
		wait = time.Duration(
			math.Ceil(seconds * float64(time.Second)),
		)
	}

	l.mu.Unlock()

	if wait <= 0 {
		if err := ctx.Err(); err != nil {
			l.refund()
			return err
		}
		return nil
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil

	case <-ctx.Done():
		l.refund()
		return ctx.Err()
	}
}

func (l *Limiter) refund() {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()

	l.refillLocked(now)

	l.tokens = math.Min(
		l.burst,
		l.tokens+1,
	)
}
