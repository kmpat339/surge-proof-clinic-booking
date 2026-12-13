package core

import (
	"sync"
	"sync/atomic"
	"time"
)

// disk runs WAL writes on their own goroutine so the node's event loop never
// waits for an fsync while there is other work to do (sending to followers,
// answering heartbeats). It also does group commit: every op that queued up
// while the previous fsync was running is written and covered by ONE fsync.
//
// Ops are numbered. The event loop gates anything that depends on durability
// on those numbers: a follower only acknowledges entries after the op that
// wrote them is durable, and the leader only counts itself toward a majority
// for entries it has made durable.
type disk struct {
	wal     *WAL
	onFsync func(time.Duration, int)
	ops     chan diskOp
	notify  chan struct{} // signalled (non-blocking) after each fsync
	done    atomic.Uint64 // highest op seq that is durable
	err     atomic.Pointer[error]
	wg      sync.WaitGroup
}

type diskOp struct {
	seq       uint64
	hs        *HardState
	install   *Snapshot // follower: write the leader's snapshot, then reset the log to it
	truncFrom uint64    // if > 0, drop entries >= truncFrom first
	entries   []Entry
	compactTo uint64     // a local snapshot at this index is durable: drop older segments
	sync      chan error // non-nil: caller waits for this op to be durable
}

func newDisk(w *WAL, onFsync func(time.Duration, int)) *disk {
	d := &disk{wal: w, onFsync: onFsync, ops: make(chan diskOp, 4096), notify: make(chan struct{}, 1)}
	d.wg.Add(1)
	go d.loop()
	return d
}

func (d *disk) loop() {
	defer d.wg.Done()
	for op := range d.ops {
		batch := []diskOp{op}
		// Group commit: take everything else that is already waiting.
	drain:
		for len(batch) < 4096 {
			select {
			case more, ok := <-d.ops:
				if !ok {
					break drain
				}
				batch = append(batch, more)
			default:
				break drain
			}
		}
		start := time.Now()
		err := d.write(batch)
		if d.onFsync != nil {
			d.onFsync(time.Since(start), len(batch))
		}
		if err != nil {
			d.err.Store(&err)
		}
		if err == nil {
			d.done.Store(batch[len(batch)-1].seq)
		}
		for _, b := range batch {
			if b.sync != nil {
				b.sync <- err
			}
		}
		select {
		case d.notify <- struct{}{}:
		default:
		}
	}
}

func (d *disk) write(batch []diskOp) error {
	for _, op := range batch {
		if op.hs != nil {
			// SaveHardState syncs on its own; it is rare (only on term changes and votes).
			if err := d.wal.SaveHardState(*op.hs); err != nil {
				return err
			}
		}
		if op.install != nil {
			// The snapshot file must be durable before the WAL says the log was
			// reset to it; recovery refuses a reset to a missing snapshot.
			if err := d.wal.SaveSnapshot(*op.install); err != nil {
				return err
			}
			if err := d.wal.ResetToSnapshot(*op.install); err != nil {
				return err
			}
			if err := pruneSnapshots(d.wal.dir); err != nil {
				return err
			}
		}
		if op.truncFrom > 0 {
			if err := d.wal.Truncate(op.truncFrom); err != nil {
				return err
			}
		}
		if len(op.entries) > 0 {
			if err := d.wal.Append(op.entries); err != nil {
				return err
			}
		}
		if op.compactTo > 0 {
			if err := d.wal.Compact(op.compactTo); err != nil {
				return err
			}
		}
	}
	return d.wal.Sync()
}

func (d *disk) close() error {
	close(d.ops)
	d.wg.Wait()
	return d.wal.Close()
}
