package domain

import (
	"math"
	"math/rand"
	"time"
)

// RetryPolicy computes the delay before a failed job's next attempt using
// capped exponential backoff with optional full jitter. It is a pure value
// type so the policy can be unit-tested in isolation and shared between the
// API (when scheduling retries) and any future scheduler service.
type RetryPolicy struct {
	BaseDelay time.Duration // delay before the first retry (attempt 1)
	MaxDelay  time.Duration // upper bound on any single delay
	Jitter    bool          // apply full jitter to avoid thundering-herd retries
}

// DefaultRetryPolicy is a sensible production default: 2s base, 5m ceiling,
// jitter on.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		BaseDelay: 2 * time.Second,
		MaxDelay:  5 * time.Minute,
		Jitter:    true,
	}
}

// NextDelay returns the wait before the given attempt number (1-based: attempt
// 1 is the first retry). The exponential term is BaseDelay * 2^(attempt-1),
// clamped to MaxDelay. With jitter enabled the result is uniformly sampled from
// [0, capped] ("full jitter"), which the AWS Architecture Blog shows minimises
// retry collisions across many clients.
//
// The exponent is computed in float64 and clamped before conversion so large
// attempt counts cannot overflow the time.Duration (int64 nanoseconds).
func (p RetryPolicy) NextDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := float64(p.BaseDelay)
	capped := base * math.Pow(2, float64(attempt-1))
	max := float64(p.MaxDelay)
	if capped > max || math.IsInf(capped, 1) {
		capped = max
	}
	if !p.Jitter {
		return time.Duration(capped)
	}
	return time.Duration(rand.Int63n(int64(capped) + 1))
}
