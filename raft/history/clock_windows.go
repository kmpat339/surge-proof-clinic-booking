//go:build windows

package history

import (
	"sync"
	"syscall"
	"unsafe"
)

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	qpc      = kernel32.NewProc("QueryPerformanceCounter")
	qpf      = kernel32.NewProc("QueryPerformanceFrequency")
	freqOnce sync.Once
	freq     int64
)

// ticks is nanoseconds from QueryPerformanceCounter (~100 ns resolution),
// unlike Go's time.Now() on Windows, which advances only on the OS clock tick.
func ticks() int64 {
	freqOnce.Do(func() { qpf.Call(uintptr(unsafe.Pointer(&freq))) })
	var c int64
	qpc.Call(uintptr(unsafe.Pointer(&c)))
	// c*1e9 would overflow after ~15 minutes of uptime at 10 MHz; split it.
	return c/freq*1e9 + c%freq*1e9/freq
}
