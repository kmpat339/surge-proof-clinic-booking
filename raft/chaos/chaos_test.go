package chaos

import (
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/check"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
)

// seeds returns the chaos seeds to run: 3 by default, CHAOS_SEEDS=N for a
// longer soak (e.g. CHAOS_SEEDS=20 go test ./raft/chaos/).
func seeds() []int64 {
	n := 3
	if v, err := strconv.Atoi(os.Getenv("CHAOS_SEEDS")); err == nil && v > 0 {
		n = v
	}
	var out []int64
	for i := 0; i < n; i++ {
		out = append(out, int64(1+i))
	}
	return out
}

func TestBookingUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	for _, seed := range seeds() {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			res := Run(t, Options{Seed: seed})

			var rep check.Report
			check.State(&rep, res.Final)
			check.History(&rep, res.Final, res.Ops)
			check.Finish(&rep)
			if !rep.Pass {
				t.Errorf("faults injected: %v", res.Faults)
				t.Fatalf("correctness violations:\n double=%v\n oversold=%v\n lost=%v\n phantom=%v\n state=%v",
					rep.DoubleBookings, rep.Oversold, rep.LostBookings, rep.Phantom, rep.StateProblem)
			}
			// The run must have done real work despite the faults.
			if rep.ConfirmedBookings == 0 || res.Outcomes[history.OpHold+":"+history.SlotTaken] == 0 {
				t.Fatalf("no real contention or progress: outcomes %v", res.Outcomes)
			}
			t.Logf("%d faults (%d kills), %d ops, %d confirmed bookings, %d unknown outcomes, %d slot_taken",
				len(res.Faults), count(res.Faults, "kill"), rep.HistoryOps, rep.ConfirmedBookings,
				rep.UnknownOutcomes, res.Outcomes[history.OpHold+":"+history.SlotTaken])
		})
	}
}

// The same chaos with snapshots every 40 log entries: restarted nodes start
// from snapshots and lagging ones catch up through InstallSnapshot, while the
// booking guarantees (no double booking, no overselling, no lost or phantom
// bookings, retries answered once) must still hold.
func TestBookingUnderChaosWithSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	var installed uint64
	for _, seed := range seeds() {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			res := Run(t, Options{Seed: 200 + seed, SnapshotEntries: 40})
			var rep check.Report
			check.State(&rep, res.Final)
			check.History(&rep, res.Final, res.Ops)
			check.Finish(&rep)
			if !rep.Pass {
				t.Errorf("faults injected: %v", res.Faults)
				t.Fatalf("correctness violations:\n double=%v\n oversold=%v\n lost=%v\n phantom=%v\n state=%v",
					rep.DoubleBookings, rep.Oversold, rep.LostBookings, rep.Phantom, rep.StateProblem)
			}
			if res.SnapshotsTaken == 0 {
				t.Fatal("no snapshots were taken")
			}
			installed += res.SnapshotsInstalled
			t.Logf("%d faults, %d ops, %d confirmed bookings, %d snapshots taken, %d installed from a leader",
				len(res.Faults), rep.HistoryOps, rep.ConfirmedBookings, res.SnapshotsTaken, res.SnapshotsInstalled)
		})
	}
	if installed == 0 {
		t.Log("note: no follower needed InstallSnapshot in these seeds")
	}
}

// The same workload with no faults: a sanity baseline (no unknown outcomes).
func TestBookingNoFaultsBaseline(t *testing.T) {
	if testing.Short() {
		t.Skip("skipped in -short mode")
	}
	res := Run(t, Options{Seed: 99, NoFaults: true, Duration: 1500 * 1e6})
	var rep check.Report
	check.State(&rep, res.Final)
	check.History(&rep, res.Final, res.Ops)
	check.Finish(&rep)
	if !rep.Pass || rep.UnknownOutcomes != 0 {
		t.Fatalf("baseline: pass=%v unknown=%d", rep.Pass, rep.UnknownOutcomes)
	}
	t.Logf("baseline: %d ops, %d confirmed bookings", rep.HistoryOps, rep.ConfirmedBookings)
}

func count(xs []string, prefix string) int {
	n := 0
	for _, x := range xs {
		if len(x) >= len(prefix) && x[:len(prefix)] == prefix {
			n++
		}
	}
	return n
}
