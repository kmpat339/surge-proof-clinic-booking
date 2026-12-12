// Package check is the correctness check every experiment run must pass
// (proposal §5.3): no double bookings, no oversold dose pools, no lost
// bookings, plus no phantom bookings and, for Raft, replicas that agree.
//
// It works on any store: the final state is a booking.Dump (the Raft store's
// /export format; other stores can be exported to the same JSON), and the
// client history comes from the load generator.
package check

import (
	"fmt"
	"reflect"
	"sort"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
)

// Report is the result of a check.
type Report struct {
	Pass bool `json:"pass"`

	// Replicas (Raft only).
	Replicas      int      `json:"replicas"`
	ReplicasAgree bool     `json:"replicas_agree"`
	Unreachable   []string `json:"unreachable,omitempty"`
	AppliedIndex  uint64   `json:"applied_index"`

	// Final state.
	Slots        int      `json:"slots"`
	SlotsBooked  int      `json:"slots_booked"`
	SlotsHeld    int      `json:"slots_held"`
	Pools        int      `json:"pools"`
	DosesBooked  int      `json:"doses_booked"`
	DosesHeld    int      `json:"doses_held"`
	DosesLeft    int      `json:"doses_left"`
	StateProblem []string `json:"state_problems,omitempty"`

	// History.
	HistoryOps        int `json:"history_ops"`
	ConfirmedBookings int `json:"confirmed_bookings"` // distinct (slot, patient) told "confirmed"
	UnknownOutcomes   int `json:"unknown_outcomes"`   // ops whose result the client never learned

	// Linearizability (Porcupine): "ok", "illegal", "unknown" (timed out), or
	// "" if not run.
	Linearizable    string `json:"linearizable,omitempty"`
	LinearizableOps int    `json:"linearizable_ops,omitempty"`

	DoubleBookings []string `json:"double_bookings"`
	Oversold       []string `json:"oversold"`
	LostBookings   []string `json:"lost_bookings"`
	Phantom        []string `json:"phantom_bookings"`
}

// Violations counts every problem found.
func (r *Report) Violations() int {
	n := len(r.StateProblem) + len(r.DoubleBookings) + len(r.Oversold) + len(r.LostBookings) + len(r.Phantom)
	if r.Replicas > 1 && !r.ReplicasAgree {
		n++
	}
	if r.Linearizable == "illegal" {
		n++
	}
	return n
}

// Replicas compares the final states of several replicas. They must be
// identical once they have applied the same log.
func Replicas(r *Report, dumps []booking.Dump) {
	r.Replicas = len(dumps)
	r.ReplicasAgree = true
	for i := 1; i < len(dumps); i++ {
		if !reflect.DeepEqual(dumps[0], dumps[i]) {
			r.ReplicasAgree = false
		}
	}
	if len(dumps) > 0 {
		r.AppliedIndex = dumps[0].AppliedIndex
	}
}

// State checks the final state on its own.
func State(r *Report, d booking.Dump) {
	r.Slots, r.Pools = len(d.Slots), len(d.Pools)
	for _, s := range d.Slots {
		switch s.Status {
		case "booked":
			r.SlotsBooked++
		case "held":
			r.SlotsHeld++
		}
		if s.Status != "open" && s.HeldBy == "" {
			r.StateProblem = append(r.StateProblem, fmt.Sprintf("slot %s/%s is %s with no patient", s.Clinic, s.ID, s.Status))
		}
	}
	for _, p := range d.Pools {
		r.DosesBooked += int(p.BookedDoses)
		r.DosesHeld += int(p.HeldDoses)
		r.DosesLeft += int(p.Remaining)
		if p.Remaining+p.HeldDoses+p.BookedDoses != p.Total {
			r.Oversold = append(r.Oversold, fmt.Sprintf("pool %s/%s: remaining %d + held %d + booked %d != total %d",
				p.Clinic, p.ID, p.Remaining, p.HeldDoses, p.BookedDoses, p.Total))
		}
		if p.BookedDoses > p.Total {
			r.Oversold = append(r.Oversold, fmt.Sprintf("pool %s/%s: %d doses booked from %d", p.Clinic, p.ID, p.BookedDoses, p.Total))
		}
	}
}

// History checks what clients were told against the final state.
func History(r *Report, d booking.Dump, ops []history.Op) {
	r.HistoryOps = len(ops)

	type key struct{ clinic, slot string }
	confirmed := map[key]map[string]bool{} // patients told "confirmed"
	tried := map[key]map[string]bool{}     // sent at least one confirm
	maybe := map[key]map[string]bool{}     // some confirm had no definite answer (unknown/error)
	add := func(m map[key]map[string]bool, k key, p string) {
		if m[k] == nil {
			m[k] = map[string]bool{}
		}
		m[k][p] = true
	}
	for _, op := range ops {
		if op.Outcome == history.Unknown {
			r.UnknownOutcomes++
		}
		if op.Op != history.OpConfirm {
			continue
		}
		k := key{op.Clinic, op.Slot}
		add(tried, k, op.Patient)
		switch op.Outcome {
		case history.OK:
			add(confirmed, k, op.Patient)
		case history.HoldExpired, history.NotFound:
			// a definite "no"
		default:
			add(maybe, k, op.Patient)
		}
	}

	slots := map[key]booking.SlotDump{}
	for _, s := range d.Slots {
		slots[key{s.Clinic, s.ID}] = s
	}
	pools := map[key]booking.PoolDump{}
	for _, p := range d.Pools {
		pools[key{p.Clinic, p.ID}] = p
	}

	for _, k := range sortedKeys(confirmed) {
		pats := sortedSet(confirmed[k])
		r.ConfirmedBookings += len(pats)
		if p, ok := pools[k]; ok {
			if len(pats) > int(p.Total) {
				r.Oversold = append(r.Oversold, fmt.Sprintf("pool %s/%s: %d patients told confirmed, only %d doses",
					k.clinic, k.slot, len(pats), p.Total))
			}
			booked := map[string]bool{}
			for _, b := range p.BookedBy {
				booked[b] = true
			}
			for _, pt := range pats {
				if !booked[pt] {
					r.LostBookings = append(r.LostBookings, fmt.Sprintf("pool %s/%s: %s was told confirmed but has no dose", k.clinic, k.slot, pt))
				}
			}
			continue
		}
		if len(pats) > 1 {
			r.DoubleBookings = append(r.DoubleBookings, fmt.Sprintf("slot %s/%s: confirmed for %v", k.clinic, k.slot, pats))
		}
		s, ok := slots[k]
		for _, pt := range pats {
			if !ok || s.Status != "booked" || s.HeldBy != pt {
				state := "missing"
				if ok {
					state = fmt.Sprintf("%s by %q", s.Status, s.HeldBy)
				}
				r.LostBookings = append(r.LostBookings, fmt.Sprintf("slot %s/%s: %s was told confirmed, store has %s", k.clinic, k.slot, pt, state))
			}
		}
	}

	// Phantom: booked in the store, but every confirm that patient sent got a
	// definite "no". (If any of their confirms had an unknown outcome, the
	// booking is legitimately possible.)
	phantom := func(k key, patient string) {
		// Not in the history at all (e.g. booked outside the recorded run), told
		// confirmed, or had an unknown outcome: all legitimate.
		if !tried[k][patient] || confirmed[k][patient] || maybe[k][patient] {
			return
		}
		r.Phantom = append(r.Phantom, fmt.Sprintf("%s/%s booked by %s, but every confirm they sent was refused", k.clinic, k.slot, patient))
	}
	for _, s := range d.Slots {
		if s.Status == "booked" {
			phantom(key{s.Clinic, s.ID}, s.HeldBy)
		}
	}
	for _, p := range d.Pools {
		for _, b := range p.BookedBy {
			phantom(key{p.Clinic, p.ID}, b)
		}
	}
}

// Finish sets Pass and sorts the lists so reports are stable.
func Finish(r *Report) {
	for _, l := range [][]string{r.StateProblem, r.DoubleBookings, r.Oversold, r.LostBookings, r.Phantom} {
		sort.Strings(l)
	}
	for _, l := range []*[]string{&r.DoubleBookings, &r.Oversold, &r.LostBookings, &r.Phantom} {
		if *l == nil {
			*l = []string{} // JSON [] rather than null
		}
	}
	r.Pass = r.Violations() == 0
}

func sortedKeys[K comparable, V any](m map[K]V) []K {
	ks := make([]K, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return fmt.Sprint(ks[i]) < fmt.Sprint(ks[j]) })
	return ks
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
