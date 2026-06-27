package domain

import (
	"testing"
	"time"
)

func TestNextDelay_ExponentialNoJitter(t *testing.T) {
	p := RetryPolicy{BaseDelay: time.Second, MaxDelay: time.Hour, Jitter: false}
	cases := map[int]time.Duration{
		1: 1 * time.Second, // base * 2^0
		2: 2 * time.Second, // base * 2^1
		3: 4 * time.Second,
		4: 8 * time.Second,
	}
	for attempt, want := range cases {
		if got := p.NextDelay(attempt); got != want {
			t.Errorf("attempt %d: got %s, want %s", attempt, got, want)
		}
	}
}

func TestNextDelay_CapsAtMax(t *testing.T) {
	p := RetryPolicy{BaseDelay: time.Second, MaxDelay: 10 * time.Second, Jitter: false}
	// Attempt 100 would be astronomically large; it must clamp to MaxDelay
	// rather than overflowing the underlying int64.
	if got := p.NextDelay(100); got != 10*time.Second {
		t.Errorf("got %s, want cap of 10s", got)
	}
}

func TestNextDelay_JitterWithinBounds(t *testing.T) {
	p := RetryPolicy{BaseDelay: time.Second, MaxDelay: time.Hour, Jitter: true}
	// With full jitter, every sample for attempt 3 must lie in [0, 4s].
	maxExpected := 4 * time.Second
	for i := 0; i < 1000; i++ {
		got := p.NextDelay(3)
		if got < 0 || got > maxExpected {
			t.Fatalf("jittered delay %s out of [0, %s]", got, maxExpected)
		}
	}
}

func TestNextDelay_ClampsAttemptFloor(t *testing.T) {
	p := RetryPolicy{BaseDelay: time.Second, MaxDelay: time.Hour, Jitter: false}
	// Attempts below 1 are treated as attempt 1.
	if got := p.NextDelay(0); got != time.Second {
		t.Errorf("got %s, want 1s", got)
	}
}
