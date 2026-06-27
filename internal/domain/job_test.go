package domain

import (
	"testing"
	"time"
)

func TestStateMachine_LegalTransitions(t *testing.T) {
	legal := []struct {
		from, to JobState
	}{
		{StatePending, StateQueued},
		{StateQueued, StateRunning},
		{StateRunning, StateCompleted},
		{StateRunning, StateFailed},
		{StateFailed, StateRetrying},
		{StateFailed, StateDeadLetter},
		{StateRetrying, StateRunning},
		{StateQueued, StateCancelled},
	}
	for _, c := range legal {
		j := &Job{State: c.from}
		if !j.CanTransition(c.to) {
			t.Errorf("expected %s -> %s to be legal", c.from, c.to)
		}
	}
}

func TestStateMachine_IllegalTransitions(t *testing.T) {
	illegal := []struct {
		from, to JobState
	}{
		{StateCompleted, StateRunning},  // terminal
		{StateCancelled, StateQueued},   // terminal
		{StateDeadLetter, StateRetrying}, // terminal
		{StatePending, StateCompleted},  // skips running
		{StateRunning, StateQueued},     // backwards
	}
	for _, c := range illegal {
		j := &Job{State: c.from}
		if j.CanTransition(c.to) {
			t.Errorf("expected %s -> %s to be illegal", c.from, c.to)
		}
	}
}

func TestTransition_UpdatesTimestampAndRejectsInvalid(t *testing.T) {
	now := time.Now()
	j := &Job{State: StateQueued}
	if err := j.Transition(StateRunning, now); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if j.State != StateRunning || !j.UpdatedAt.Equal(now) {
		t.Fatalf("state/timestamp not updated: %+v", j)
	}
	if err := j.Transition(StateQueued, now); err != ErrInvalidTransition {
		t.Fatalf("expected ErrInvalidTransition, got %v", err)
	}
}

func TestRetriesLeft(t *testing.T) {
	// MaxRetries=2 allows three total runs (the first plus two retries).
	// RetriesLeft is evaluated after the just-completed attempt's counter is
	// incremented: it is true after attempts 1 and 2 (a retry remains) and
	// false from attempt 3 on (retries exhausted -> dead letter).
	j := &Job{MaxRetries: 2}
	for _, tc := range []struct {
		attempts int
		want     bool
	}{
		{1, true},
		{2, true},
		{3, false},
		{4, false},
	} {
		j.Attempts = tc.attempts
		if got := j.RetriesLeft(); got != tc.want {
			t.Errorf("attempts=%d: RetriesLeft=%v want %v", tc.attempts, got, tc.want)
		}
	}
}

func TestClampPriority(t *testing.T) {
	for _, tc := range []struct{ in, want int }{
		{-5, 0},
		{0, 0},
		{5, 5},
		{9, 9},
		{15, PriorityMax},
	} {
		j := &Job{Priority: tc.in}
		j.ClampPriority()
		if j.Priority != tc.want {
			t.Errorf("ClampPriority(%d)=%d want %d", tc.in, j.Priority, tc.want)
		}
	}
}
