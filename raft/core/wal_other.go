//go:build !linux

package core

import "os"

// dataSync falls back to a full fsync (on macOS Go's Sync is F_FULLFSYNC; on
// Windows it is FlushFileBuffers).
func dataSync(f *os.File) error { return f.Sync() }

// preallocate is a no-op off Linux: segments grow as they are written.
func preallocate(*os.File, int64) error { return nil }

const canPreallocate = false
