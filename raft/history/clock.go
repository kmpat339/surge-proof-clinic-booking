package history

import "time"

// Now returns the current time in Unix nanoseconds from a high-resolution
// clock, for Op.Start and Op.End.
//
// Why not time.Now(): on Windows, Go's clock only advances on the OS clock
// tick (0.5-15.6 ms). Operations that really happened one after another then
// get equal timestamps and look concurrent to the linearizability checker,
// whose search grows exponentially with concurrency: a 1 ms clock turned
// 2-second checks into out-of-memory timeouts. This clock uses the CPU's
// performance counter on Windows (~100 ns) and Go's monotonic clock elsewhere
// (ns on Linux), anchored to wall time once so different processes on one
// machine produce comparable timestamps.
func Now() int64 { return baseWall + ticks() - baseTicks }

var (
	baseWall  = time.Now().UnixNano()
	baseTicks = ticks()
)
