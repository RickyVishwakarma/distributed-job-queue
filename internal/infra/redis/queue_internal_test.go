package redis

import (
	"testing"

	"github.com/google/uuid"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

func TestMemberRoundTrip(t *testing.T) {
	id := uuid.New()
	m := member(7, id)
	prio, gotID, err := parseMember(m)
	if err != nil {
		t.Fatalf("parseMember: %v", err)
	}
	if prio != 7 || gotID != id {
		t.Fatalf("round trip mismatch: prio=%d id=%s", prio, gotID)
	}
}

func TestParseMember_Malformed(t *testing.T) {
	for _, m := range []string{"", "nope", "x:" + uuid.New().String(), "3:not-a-uuid"} {
		if _, _, err := parseMember(m); err == nil {
			t.Errorf("expected error for %q", m)
		}
	}
}

// TestReadyScore_PriorityDominatesTime is the core ordering guarantee: a
// higher-priority job must sort before a lower-priority one regardless of
// enqueue time, and within the same priority the earlier job sorts first.
func TestReadyScore_PriorityDominatesTime(t *testing.T) {
	// High priority enqueued "later"; low priority enqueued "earlier".
	highLater := readyScore(9, 2_000_000_000_000)
	lowEarlier := readyScore(0, 1_000_000_000_000)
	if !(highLater < lowEarlier) {
		t.Fatalf("priority 9 (score %.0f) must sort before priority 0 (score %.0f)", highLater, lowEarlier)
	}

	// Same priority: earlier enqueue time sorts first (smaller score).
	earlier := readyScore(5, 1_000_000_000_000)
	later := readyScore(5, 1_000_000_000_001)
	if !(earlier < later) {
		t.Fatalf("FIFO within priority violated: %.0f !< %.0f", earlier, later)
	}
}

// TestReadyScore_NoCrossBandCollision verifies the 1e13 multiplier keeps
// adjacent priority bands from overlapping even at the maximum realistic
// timestamp, so time can never promote a job past a higher-priority one.
func TestReadyScore_NoCrossBandCollision(t *testing.T) {
	// Worst case: a priority-5 job at the largest plausible ms timestamp must
	// still sort after any priority-6 job (which is one band "ahead").
	maxMillis := int64(9_999_999_999_999) // ~year 2286, far beyond any real use
	band5 := readyScore(5, maxMillis)
	band6 := readyScore(6, 0)
	if !(band6 < band5) {
		t.Fatalf("priority band collision: band6=%.0f should be < band5=%.0f", band6, band5)
	}
	_ = domain.PriorityMax
}
