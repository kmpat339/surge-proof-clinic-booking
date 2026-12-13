package history

import (
	"testing"
	"time"
)

// The history clock must be fine-grained: many back-to-back readings must be
// strictly increasing far more often than a ~1 ms OS-tick clock would allow.
func TestClockResolution(t *testing.T) {
	const n = 10000
	distinct, prev := 0, Now()
	start := time.Now()
	for i := 0; i < n; i++ {
		v := Now()
		if v < prev {
			t.Fatalf("clock went backwards: %d -> %d", prev, v)
		}
		if v > prev {
			distinct++
		}
		prev = v
	}
	elapsed := time.Since(start)
	// A 1 ms clock gives at most elapsed/1ms+1 distinct values.
	if limit := int(elapsed/time.Millisecond) + 2; distinct <= limit && distinct < n/10 {
		t.Fatalf("clock too coarse: %d distinct readings in %v", distinct, elapsed)
	}
	if d := Now() - time.Now().UnixNano(); d > int64(time.Second) || d < -int64(time.Second) {
		t.Fatalf("history clock is %v away from wall time", time.Duration(d))
	}
}
