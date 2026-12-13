package booking

import (
	"sort"
	"strconv"
	"strings"
)

// Escrow for dose pools across Raft groups (O'Neil's escrow method; the
// "bounded counter" CRDT is the same idea). With Multi-Raft a pool whose ID
// starts with EscrowPrefix is split into one share per group. A patient's
// hold goes to the group picked by hashing (clinic, pool, patient), so every
// group hands out doses from its own share with no coordination, and holds
// can never exceed a share: overselling stays impossible. When a share runs
// low, the rebalancer moves doses with three idempotent log commands:
//
//	debit (source group)  -> doses leave the share and wait "in transit"
//	credit (target group) -> doses join the target's share (once per transfer ID)
//	settle (source group) -> the in-transit record is dropped
//
// Doses in transit are counted, so total = sum of shares + in transit at
// every moment, whatever crashes in between: the rebalancer finishes any
// debited-but-unsettled transfer it finds.
//
// The price: a hold may be told "sold out" by its group while another group
// still has doses, until a rebalance moves some over. No overselling, and the
// pool still sells out completely, but not instantly linearizable as one
// counter. That is the trade escrow makes everywhere it is used.

// EscrowPrefix marks a dose pool that is split over the groups.
const EscrowPrefix = "escrow-"

// IsEscrow reports whether a pool ID names an escrowed pool.
func IsEscrow(id string) bool { return strings.HasPrefix(id, EscrowPrefix) }

// Transfer is doses debited from this group's share on their way to another.
type Transfer struct {
	ID           string
	Clinic, Pool string
	Doses        uint32
	Target       int
}

func (f *FSM) escrowDebit(c Command) Result {
	if _, ok := f.outgoing[c.IdemKey]; ok {
		return Result{} // retry of a debit that already happened
	}
	p, ok := f.pools[key(c.Clinic, c.ID)]
	if !ok {
		return Result{Code: CodeNotFound}
	}
	f.expireDoses(key(c.Clinic, c.ID), p)
	if c.Total == 0 || p.remaining < c.Total {
		return Result{Code: CodeSlotTaken} // not enough free doses to give away
	}
	target, err := strconv.Atoi(c.Patient)
	if err != nil {
		return Result{Code: CodeBadRequest}
	}
	p.remaining -= c.Total
	p.total -= c.Total
	f.outgoing[c.IdemKey] = Transfer{ID: c.IdemKey, Clinic: c.Clinic, Pool: c.ID, Doses: c.Total, Target: target}
	return Result{}
}

func (f *FSM) escrowCredit(c Command) Result {
	if f.credited[c.IdemKey] {
		return Result{} // already credited
	}
	p, ok := f.pools[key(c.Clinic, c.ID)]
	if !ok {
		return Result{Code: CodeNotFound}
	}
	p.remaining += c.Total
	p.total += c.Total
	f.credited[c.IdemKey] = true
	return Result{}
}

// EscrowShare is one group's share of an escrowed pool, as this replica sees it.
type EscrowShare struct {
	Clinic, Pool     string
	Total, Remaining uint32
}

// EscrowState returns this group's escrowed pool shares and its outgoing
// (debited, unsettled) transfers, for the rebalancer.
func (f *FSM) EscrowState() ([]EscrowShare, []Transfer) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var shares []EscrowShare
	for _, p := range f.pools {
		if IsEscrow(p.id) {
			shares = append(shares, EscrowShare{Clinic: p.clinic, Pool: p.id, Total: p.total, Remaining: f.dosesAvailable(p, f.now)})
		}
	}
	sort.Slice(shares, func(i, j int) bool {
		return key(shares[i].Clinic, shares[i].Pool) < key(shares[j].Clinic, shares[j].Pool)
	})
	var out []Transfer
	for _, t := range f.outgoing {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return shares, out
}
