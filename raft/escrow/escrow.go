// Package escrow moves doses between the shares of an escrowed dose pool
// (one share per Raft group; see raft/booking/escrow.go for the commands and
// why the totals always add up).
//
// One rebalancer acts at a time: the one on the node that leads group 0.
// Every step is idempotent, so a crash at any point (or two rebalancers
// overlapping during a leader change) at worst repeats a step:
//
//  1. Finish what is in flight: every transfer debited but not settled gets
//     its credit (a no-op if already applied) and then its settle.
//  2. Rebalance: for each pool, if some group's share has run dry while
//     another still has doses, move half the difference from the fullest to
//     the emptiest (debit, credit, settle).
package escrow

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// Submitter sends one escrow step to its group's leader (*client.Client does).
type Submitter interface {
	Escrow(ctx context.Context, req wire.EscrowRequest) error
}

// Rebalancer moves doses between escrow shares.
type Rebalancer struct {
	Client Submitter
	// View returns every group's escrow state (from this node's replicas; a
	// little stale is fine: debits are checked again in the source group's log).
	View func() []wire.EscrowGroup
	// Active reports whether this node should act now (it leads group 0).
	Active func() bool
	// LowWater: a share at or below this many free doses gets refilled.
	LowWater uint32
	// Interval between passes (default 50 ms).
	Interval time.Duration

	seq      atomic.Uint64
	idPrefix string
	moved    atomic.Uint64
}

// Moved returns how many doses this rebalancer has moved.
func (r *Rebalancer) Moved() uint64 { return r.moved.Load() }

// Run passes until ctx ends.
func (r *Rebalancer) Run(ctx context.Context) {
	if r.Interval == 0 {
		r.Interval = 50 * time.Millisecond
	}
	tk := time.NewTicker(r.Interval)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
		}
		if r.Active == nil || r.Active() {
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			r.Step(sctx)
			cancel()
		}
	}
}

// Step does one pass: finish in-flight transfers, then rebalance.
func (r *Rebalancer) Step(ctx context.Context) error {
	if r.idPrefix == "" {
		r.idPrefix = fmt.Sprintf("x%d-", time.Now().UnixNano())
	}
	view := r.View()
	for g, gv := range view {
		for _, t := range gv.Outgoing {
			if err := r.finish(ctx, g, t); err != nil {
				return err
			}
		}
	}
	type share struct {
		group     int
		remaining uint32
	}
	pools := map[[2]string][]share{}
	var order [][2]string
	for g, gv := range view {
		for _, s := range gv.Shares {
			k := [2]string{s.Clinic, s.Pool}
			if _, ok := pools[k]; !ok {
				order = append(order, k)
			}
			pools[k] = append(pools[k], share{g, s.Remaining})
		}
	}
	for _, k := range order {
		shares := pools[k]
		lo, hi := shares[0], shares[0]
		for _, s := range shares[1:] {
			if s.remaining < lo.remaining {
				lo = s
			}
			if s.remaining > hi.remaining {
				hi = s
			}
		}
		if lo.remaining > r.LowWater || hi.remaining < 2 || hi.group == lo.group {
			continue
		}
		n := (hi.remaining - lo.remaining) / 2
		t := wire.EscrowTransfer{ID: r.idPrefix + fmt.Sprint(r.seq.Add(1)), Clinic: k[0], Pool: k[1], Doses: n, Target: lo.group}
		err := r.Client.Escrow(ctx, wire.EscrowRequest{Op: "debit", Group: hi.group, Clinic: t.Clinic, Pool: t.Pool,
			Doses: n, Transfer: t.ID, Target: t.Target})
		if err != nil {
			continue // not enough free any more (holds raced us), or no leader: next pass
		}
		if err := r.finish(ctx, hi.group, t); err != nil {
			return err
		}
		r.moved.Add(uint64(n))
	}
	return nil
}

// finish credits a debited transfer to its target and settles it at the source.
func (r *Rebalancer) finish(ctx context.Context, source int, t wire.EscrowTransfer) error {
	if err := r.Client.Escrow(ctx, wire.EscrowRequest{Op: "credit", Group: t.Target, Clinic: t.Clinic, Pool: t.Pool,
		Doses: t.Doses, Transfer: t.ID}); err != nil {
		return err
	}
	return r.Client.Escrow(ctx, wire.EscrowRequest{Op: "settle", Group: source, Clinic: t.Clinic, Pool: t.Pool, Transfer: t.ID})
}
