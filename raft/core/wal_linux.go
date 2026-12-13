//go:build linux

package core

import (
	"os"
	"syscall"
)

// dataSync makes written data durable with fdatasync: unlike fsync it skips
// metadata that is not needed to read the data back (modification time).
// Because segments are preallocated, appends do not change the file size
// either, so fdatasync has nothing but the data to flush.
func dataSync(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}

// preallocate reserves size bytes for f (zero-filled), so later appends write
// into blocks that already exist and the file size never changes.
func preallocate(f *os.File, size int64) error {
	for {
		err := syscall.Fallocate(int(f.Fd()), 0, 0, size)
		if err != syscall.EINTR {
			if err == syscall.EOPNOTSUPP {
				return nil // filesystem without fallocate: just grow as we write
			}
			return err
		}
	}
}

const canPreallocate = true
