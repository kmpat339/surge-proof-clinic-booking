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
func (r *Replica) readBarrier(ctx context.Context) error {
	s := r.node.Status()
	if s.Role != core.Leader {
		return &core.NotLeaderError{Leader: s.Leader}
	}
	if s.LeaseValid(time.Now()) && r.fsm.Applied() >= s.TermStart {
		r.leaseReads.Add(1)
		return nil
	}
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

// readTime is the time reads judge hold expiry at: the leader's clock, but
// never earlier than the state machine's own time.
func (r *Replica) readTime() time.Time {
	now := r.cfg.Clock().UTC()
	if f := r.fsm.Now(); f.After(now) {
		return f
	}
	return now
}
