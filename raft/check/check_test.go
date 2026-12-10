package check

import (
	"strings"
	"testing"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
)

func confirmOp(slot, patient, outcome string) history.Op {
	return history.Op{Op: history.OpConfirm, Clinic: "c1", Slot: slot, Patient: patient, Outcome: outcome}
}

func baseState() booking.Dump {
	return booking.Dump{
		Slots: []booking.SlotDump{
			{Clinic: "c1", ID: "s1", Status: "booked", HeldBy: "alice"},
			{Clinic: "c1", ID: "s2", Status: "open"},
		},
		Pools: []booking.PoolDump{{Clinic: "c1", ID: "pool", Total: 2, Remaining: 1, BookedDoses: 1, BookedBy: []string{"bob"}}},
	}
}

func runCheck(d booking.Dump, ops []history.Op) Report {
	var r Report
	State(&r, d)
	History(&r, d, ops)
	Finish(&r)
	return r
}

func TestCleanRunPasses(t *testing.T) {
	ops := []history.Op{
		confirmOp("s1", "alice", history.OK),
		confirmOp("s2", "carol", history.HoldExpired), // refused, and s2 is open: consistent
		confirmOp("pool", "bob", history.OK),
		{Op: history.OpHold, Clinic: "c1", Slot: "s2", Patient: "dave", Outcome: history.Unknown},
	}
	r := runCheck(baseState(), ops)
	if !r.Pass || r.ConfirmedBookings != 2 || r.UnknownOutcomes != 1 {
		t.Fatalf("clean run failed: %+v", r)
	}
}

func TestDetectsDoubleBooking(t *testing.T) {
	r := runCheck(baseState(), []history.Op{confirmOp("s1", "alice", history.OK), confirmOp("s1", "eve", history.OK)})
	if r.Pass || len(r.DoubleBookings) != 1 || len(r.LostBookings) != 1 {
		t.Fatalf("double booking not detected: %+v", r)
	}
}

func TestDetectsLostBooking(t *testing.T) {
	r := runCheck(baseState(), []history.Op{confirmOp("s2", "frank", history.OK)})
	if r.Pass || len(r.LostBookings) != 1 || !strings.Contains(r.LostBookings[0], "frank") {
		t.Fatalf("lost booking not detected: %+v", r)
	}
	// A dose the patient was told about but does not have.
	r = runCheck(baseState(), []history.Op{confirmOp("pool", "gina", history.OK)})
	if r.Pass || len(r.LostBookings) != 1 {
		t.Fatalf("lost dose not detected: %+v", r)
	}
}

func TestDetectsOversold(t *testing.T) {
	d := baseState()
	d.Pools[0].BookedBy = []string{"bob", "h1", "h2"}
	r := runCheck(d, []history.Op{confirmOp("pool", "bob", history.OK), confirmOp("pool", "h1", history.OK), confirmOp("pool", "h2", history.OK)})
	if r.Pass || len(r.Oversold) == 0 {
		t.Fatalf("oversold confirmations not detected: %+v", r)
	}
	d = baseState()
	d.Pools[0].Remaining = 2 // remaining + booked = 3 > total 2: accounting broken
	r = runCheck(d, nil)
	if r.Pass || len(r.Oversold) != 1 {
		t.Fatalf("broken dose accounting not detected: %+v", r)
	}
}

// Booked in the store although every confirm was refused: impossible unless
// the store applied something it reported as failed.
func TestDetectsPhantomButAllowsUnknown(t *testing.T) {
	r := runCheck(baseState(), []history.Op{confirmOp("s1", "alice", history.HoldExpired)})
	if r.Pass || len(r.Phantom) != 1 {
		t.Fatalf("phantom booking not detected: %+v", r)
	}
	// If one of her confirms timed out, the booking may legitimately exist.
	r = runCheck(baseState(), []history.Op{confirmOp("s1", "alice", history.HoldExpired), confirmOp("s1", "alice", history.Unknown)})
	if !r.Pass {
		t.Fatalf("unknown outcome should allow the booking: %+v", r)
	}
}

func TestReplicasMustAgree(t *testing.T) {
	a, b := baseState(), baseState()
	var r Report
	Replicas(&r, []booking.Dump{a, b})
	State(&r, a)
	Finish(&r)
	if !r.Pass || !r.ReplicasAgree {
		t.Fatalf("identical replicas: %+v", r)
	}
	b.Slots[1].Status, b.Slots[1].HeldBy = "held", "zed"
	r = Report{}
	Replicas(&r, []booking.Dump{a, b})
	State(&r, a)
	Finish(&r)
	if r.Pass || r.ReplicasAgree {
		t.Fatalf("diverged replicas not detected: %+v", r)
	}
}
