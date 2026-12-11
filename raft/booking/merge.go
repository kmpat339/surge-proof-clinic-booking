package booking

import "sort"

// MergeDumps combines the exports of several Raft groups (Multi-Raft) into
// one, as if a single state machine held every clinic. Each clinic lives in
// exactly one group, so slots and pools never overlap. AppliedIndex becomes
// the sum over groups (it only serves to tell whether replicas have caught up).
func MergeDumps(ds []Dump) Dump {
	if len(ds) == 1 {
		return ds[0]
	}
	var out Dump
	for i, d := range ds {
		if i == 0 {
			out.Policy = d.Policy
		}
		out.AppliedIndex += d.AppliedIndex
		if d.Now.After(out.Now) {
			out.Now = d.Now
		}
		out.Slots = append(out.Slots, d.Slots...)
		out.Pools = append(out.Pools, d.Pools...)
		out.EscrowInTransit += d.EscrowInTransit
		out.ActiveHolds += d.ActiveHolds
		out.IdemRecords += d.IdemRecords
		out.Stats.HoldsGranted += d.Stats.HoldsGranted
		out.Stats.HoldsRejected += d.Stats.HoldsRejected
		out.Stats.Confirms += d.Stats.Confirms
		out.Stats.Releases += d.Stats.Releases
		out.Stats.Expired += d.Stats.Expired
		out.Stats.Replays += d.Stats.Replays
	}
	sort.Slice(out.Slots, func(i, j int) bool {
		return key(out.Slots[i].Clinic, out.Slots[i].ID) < key(out.Slots[j].Clinic, out.Slots[j].ID)
	})
	sort.Slice(out.Pools, func(i, j int) bool {
		return key(out.Pools[i].Clinic, out.Pools[i].ID) < key(out.Pools[j].Clinic, out.Pools[j].ID)
	})
	// An escrowed pool has a share in every group: add them back into one
	// pool. Doses in transit count toward its total (they belong to it).
	merged := out.Pools[:0]
	for _, p := range out.Pools {
		if n := len(merged); n > 0 && merged[n-1].Clinic == p.Clinic && merged[n-1].ID == p.ID {
			m := &merged[n-1]
			m.Total += p.Total
			m.Remaining += p.Remaining
			m.HeldDoses += p.HeldDoses
			m.BookedDoses += p.BookedDoses
			m.BookedBy = append(m.BookedBy, p.BookedBy...)
			sort.Strings(m.BookedBy)
			continue
		}
		merged = append(merged, p)
	}
	out.Pools = merged
	return out
}
