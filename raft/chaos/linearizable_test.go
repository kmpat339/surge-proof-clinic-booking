package chaos

import (
	"fmt"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/check"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/linearize"
)

func poolTotals(d booking.Dump) map[string]int {
	m := map[string]int{}
	for _, p := range d.Pools {
		m[p.Clinic+"/"+p.ID] = int(p.Total)
	}
	return m
}

// Every chaos history must be linearizable: there is one order of all client
// operations, consistent with real time, in which every answer is what a
// correct single-machine store would give.
func TestChaosHistoriesAreLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipped in -short mode")
	}
	for _, seed := range seeds() {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			// Fewer workers than the main chaos test: less concurrency per key keeps
			// the linearizability search tractable (Jepsen does the same).
			res := Run(t, Options{Seed: 100 + seed, Workers: 8, Duration: 3 * time.Second})
			lin := linearize.Check(res.Ops, poolTotals(res.Final), 2*time.Minute)
			t.Logf("%d history ops -> %d Porcupine ops over %d keys, checked in %v: %s (%d faults)",
				len(res.Ops), lin.Operations, lin.Keys, lin.Took.Round(time.Millisecond), lin.Verdict, len(res.Faults))
			if lin.Verdict != porcupine.Ok {
				viz := filepath.Join(os.TempDir(), fmt.Sprintf("raft-linearizability-seed%d.html", seed))
				lin.Visualize(viz)
				t.Fatalf("history is %s; faults %v; visualization: %s", lin.Verdict, res.Faults, viz)
			}
		})
	}
}

// Linearizability must also hold when nodes recover from snapshots.
func TestChaosWithSnapshotsIsLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipped in -short mode")
	}
	for _, seed := range seeds() {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			res := Run(t, Options{Seed: 300 + seed, Workers: 8, Duration: 3 * time.Second, SnapshotEntries: 40})
			lin := linearize.Check(res.Ops, poolTotals(res.Final), 2*time.Minute)
			t.Logf("%d history ops, %d snapshots taken, %d installed: %s", len(res.Ops), res.SnapshotsTaken, res.SnapshotsInstalled, lin.Verdict)
			if lin.Verdict != porcupine.Ok {
				t.Fatalf("history is %s; faults %v", lin.Verdict, res.Faults)
			}
		})
	}
}

// The checker must have teeth on real data: insert ONE stale read into a real
// history (a list that shows a confirmed-booked slot as open, shortly after
// the booking completed) and it must be caught.
func TestLinearizabilityCatchesStaleRead(t *testing.T) {
	if testing.Short() {
		t.Skip("skipped in -short mode")
	}
	// A small history: proving a history ILLEGAL means ruling out every order,
	// which costs far more than finding one legal order.
	res := Run(t, Options{Seed: 7, NoFaults: true, Workers: 4, Duration: 600 * time.Millisecond})
	if v := linearize.Check(res.Ops, poolTotals(res.Final), time.Minute).Verdict; v != porcupine.Ok {
		t.Fatalf("clean history: %s", v)
	}
	var booked *history.Op
	for i := range res.Ops {
		o := res.Ops[i]
		if o.Op == history.OpConfirm && o.Outcome == history.OK && !linearize.IsPool(o.Slot) {
			booked = &res.Ops[i]
			break
		}
	}
	if booked == nil {
		t.Fatal("no confirmed slot booking in the history")
	}
	stale := history.Op{Client: 999, Op: history.OpList, Clinic: booked.Clinic, Outcome: history.OK,
		Start: booked.End + int64(50*time.Millisecond), End: booked.End + int64(60*time.Millisecond),
		Open: []string{booked.Slot}}
	tampered := append(append([]history.Op{}, res.Ops...), stale)
	lin := linearize.Check(tampered, poolTotals(res.Final), time.Minute)
	if lin.Verdict != porcupine.Illegal {
		t.Fatalf("stale read of booked slot %s was not caught: %s", booked.Slot, lin.Verdict)
	}
	t.Logf("one stale read in %d ops: %s (as it should be)", len(tampered), lin.Verdict)
}

// Multi-Raft under chaos: three groups over six clinics. Every operation
// touches one clinic, hence one group, and linearizability is per object, so
// the whole history must still be linearizable and every booking rule hold.
func TestMultiRaftChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("skipped in -short mode")
	}
	for _, seed := range seeds() {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			res := Run(t, Options{Seed: 400 + seed, Workers: 12, Duration: 3 * time.Second, Groups: 3, Clinics: 6})
			var rep check.Report
			check.State(&rep, res.Final)
			check.History(&rep, res.Final, res.Ops)
			check.Finish(&rep)
			if !rep.Pass {
				t.Fatalf("violations: double=%v oversold=%v lost=%v phantom=%v state=%v (faults %v)",
					rep.DoubleBookings, rep.Oversold, rep.LostBookings, rep.Phantom, rep.StateProblem, res.Faults)
			}
			lin := linearize.Check(res.Ops, poolTotals(res.Final), 2*time.Minute)
			t.Logf("%d ops, %d confirmed bookings, %d faults: %s", len(res.Ops), rep.ConfirmedBookings, len(res.Faults), lin.Verdict)
			if lin.Verdict != porcupine.Ok {
				t.Fatalf("history is %s; faults %v", lin.Verdict, res.Faults)
			}
		})
	}
}
