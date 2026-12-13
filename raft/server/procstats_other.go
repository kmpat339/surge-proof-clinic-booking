//go:build !unix

package server

// processCPUSeconds is not implemented on this platform (e.g. Windows dev
// machines); the metric is simply not exported there.
func processCPUSeconds() (float64, bool) { return 0, false }
