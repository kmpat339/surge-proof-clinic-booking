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
	return out
}
