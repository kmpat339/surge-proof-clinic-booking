//go:build !windows

package history

import "time"

var monoStart = time.Now()

// ticks is nanoseconds from Go's monotonic clock (nanosecond resolution on Linux).
func ticks() int64 { return int64(time.Since(monoStart)) }
