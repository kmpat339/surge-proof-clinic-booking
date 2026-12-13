package replica

import (
	"context"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
)

// readBarrier returns once this node's state machine reflects every write that
// completed before the call, so a read after it is linearizable.
//
//   - Lease read (normal case, no network): while the lease is valid no other
//     leader exists, and every write already answered to a client is applied
//     here (same argument as the fast path: we answer only after applying, and
//     earlier leaders' answered writes are at or before our no-op).
//   - ReadIndex (fallback, one heartbeat round): when there is no valid lease
//     (just elected, or leases disabled), confirm with a majority that we are
//     still leader, then wait until the commit index from that moment is applied.
//
// With a lease, the caller must confirm it still holds AFTER reading (see
// leasedRead): a read is only covered by the lease if the lease was valid
// when the read finished.
func (r *Replica) readBarrier(ctx context.Context) (leaseTerm uint64, err error) {
	s := r.node.Status()
	if s.Role != core.Leader {
		return 0, &core.NotLeaderError{Leader: s.Leader}
	}
	if s.LeaseValid(time.Now()) && r.fsm.Applied() >= s.TermStart {
		return s.Term, nil
	}
	return 0, r.readIndexBarrier(ctx)
}

func (r *Replica) readIndexBarrier(ctx context.Context) error {
	idx, err := r.node.ReadIndex(ctx)
	if err != nil {
		return err
	}
	if err := r.fsm.WaitApplied(ctx, idx); err != nil {
		return err
	}
	r.readIndexReads.Add(1)
	return nil
}

// leasedRead runs read linearizably: under the lease when possible (checked
// before and after the read), otherwise after a ReadIndex round.
func leasedRead[T any](r *Replica, ctx context.Context, read func() T) (T, error) {
	var zero T
	term, err := r.readBarrier(ctx)
	if err != nil {
		return zero, err
	}
	out := read()
	if term == 0 {
		return out, nil // ReadIndex path
	}
	if stillLeased(r.node.Status(), term) {
		r.leaseReads.Add(1)
		return out, nil
	}
	// The lease ended while we were reading: confirm leadership the slow way.
	if err := r.readIndexBarrier(ctx); err != nil {
		return zero, err
	}
	return read(), nil
}

// stillLeased reports whether s still holds the lease it had in term.
func stillLeased(s core.Status, term uint64) bool {
	return s.Term == term && s.LeaseValid(time.Now())
}

// readTime is the time reads judge hold expiry at: the leader's clock, but
// never earlier than the state machine's own time.
func (r *Replica) readTime() time.Time {
	now := r.cfg.Clock().UTC()
	if f := r.fsm.Now(); f.After(now) {
		return f
	}
	return now
}
