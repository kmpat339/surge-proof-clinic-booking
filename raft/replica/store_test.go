package replica

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

var day = time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

func demo(clinic string, n int) []slotstore.Slot {
	var out []slotstore.Slot
	for i := 0; i < n; i++ {
		start := day.Add(time.Duration(i) * 15 * time.Minute)
		out = append(out, slotstore.Slot{ClinicID: clinic, SlotID: start.Format("2006-01-02T15:04"),
			Type: "covid-vaccine", Start: start})
	}
	return out
}

func ids(slots []slotstore.Slot) []string {
	out := []string{}
	for _, s := range slots {
		out = append(out, s.SlotID)
	}
	return out
}

// The replica behaves like the other slot stores through the shared interface,
// with the same errors.
func TestStoreInterface(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	var st slotstore.Store = l
	if err := l.SeedSlots(ctx, demo("clinic-1", 3)); err != nil {
		t.Fatal(err)
	}
	open, err := st.ListOpen(ctx, "clinic-1", "covid-vaccine")
	if err != nil || len(open) != 3 {
		t.Fatalf("ListOpen: %v %v", ids(open), err)
	}
	first := open[0].SlotID

	h, err := st.Hold(ctx, "clinic-1", first, "alice", "k1")
	if err != nil || h.PatientID != "alice" || h.ExpiresAt.IsZero() {
		t.Fatalf("hold: %+v %v", h, err)
	}
	if open, _ = st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 2 {
		t.Fatalf("held slot still listed: %v", ids(open))
	}
	if _, err := st.Hold(ctx, "clinic-1", first, "bob", "k2"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("bob: want ErrSlotTaken, got %v", err)
	}
	if _, err := st.Hold(ctx, "clinic-1", open[0].SlotID, "alice", "k3"); !errors.Is(err, slotstore.ErrPatientHasHold) {
		t.Fatalf("alice second hold: want ErrPatientHasHold, got %v", err)
	}
	if _, err := st.Hold(ctx, "clinic-1", "no-such-slot", "carol", "k4"); !errors.Is(err, slotstore.ErrNotFound) {
		t.Fatalf("unknown slot: want ErrNotFound, got %v", err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("confirm retry: %v", err)
	}
	if err := st.Release(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("release after booking: want ErrHoldExpired, got %v", err)
	}
	if open, _ = st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 2 {
		t.Fatalf("after booking: %v", ids(open))
	}
	if open, _ = st.ListOpen(ctx, "clinic-9", "covid-vaccine"); open == nil || len(open) != 0 {
		t.Fatalf("empty clinic: %#v", open)
	}
	for id, r := range c.reps {
		if r != l {
			if _, err := r.ListOpen(ctx, "clinic-1", "covid-vaccine"); !core.IsNotLeader(err) {
				t.Fatalf("%s ListOpen: want NotLeaderError, got %v", id, err)
			}
		}
	}
	c.converge(3 * time.Second)
}

// Same race as the memstore test (E2): 100 patients, one slot, through the
// interface. Exactly one wins.
func TestStoreRaceOneWinner(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	if err := l.SeedSlots(ctx, demo("clinic-1", 1)); err != nil {
		t.Fatal(err)
	}
	var st slotstore.Store = l
	slot := demo("clinic-1", 1)[0].SlotID
	start := make(chan struct{})
	var winners atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, err := st.Hold(ctx, "clinic-1", slot, fmt.Sprintf("patient-%d", i), fmt.Sprintf("key-%d", i))
			switch {
			case err == nil:
				winners.Add(1)
			case !errors.Is(err, slotstore.ErrSlotTaken):
				t.Errorf("patient %d: %v", i, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("%d winners", winners.Load())
	}
}

// With leases off, reads use ReadIndex and are still linearizable: a read
// right after a write sees it.
func TestListOpenReadIndexFallback(t *testing.T) {
	c := newClusterWith(t, Config{}, func(nc *core.Config) { nc.DisableCheckQuorum = true })
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	if err := l.SeedSlots(ctx, demo("clinic-1", 5)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		open, err := l.ListOpen(ctx, "clinic-1", "covid-vaccine")
		if err != nil || len(open) != 5-i {
			t.Fatalf("read %d: %v %v", i, ids(open), err)
		}
		if _, err := l.Hold(ctx, "clinic-1", open[0].SlotID, fmt.Sprintf("p%d", i), "k"); err != nil {
			t.Fatal(err)
		}
	}
	st := l.Stats()
	if st.LeaseReads != 0 || st.ReadIndexReads != 5 {
		t.Fatalf("want 5 ReadIndex reads and no lease reads, got %+v", st)
	}
}

func TestListOpenUsesLease(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	if err := l.SeedSlots(ctx, demo("clinic-1", 2)); err != nil {
		t.Fatal(err)
	}
	waitLease(t, l)
	before := l.Stats()
	for i := 0; i < 100; i++ {
		if _, err := l.ListOpen(ctx, "clinic-1", "covid-vaccine"); err != nil {
			t.Fatal(err)
		}
	}
	after := l.Stats()
	if after.LeaseReads-before.LeaseReads != 100 || after.ReadIndexReads != before.ReadIndexReads {
		t.Fatalf("reads did not use the lease: before %+v after %+v", before, after)
	}
}

// A hold acknowledged by the old leader must be visible on the new leader's
// very first read (read-your-writes across failover).
func TestReadAfterFailover(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	if err := l.SeedSlots(ctx, demo("clinic-1", 3)); err != nil {
		t.Fatal(err)
	}
	h, err := l.Hold(ctx, "clinic-1", demo("clinic-1", 1)[0].SlotID, "alice", "k")
	if err != nil {
		t.Fatal(err)
	}
	c.stop(l.Node().Status().ID)
	nl := c.leader(5 * time.Second)
	var open []slotstore.Slot
	deadline := time.Now().Add(5 * time.Second)
	for {
		open, err = nl.ListOpen(ctx, "clinic-1", "covid-vaccine")
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range open {
		if s.SlotID == h.SlotID {
			t.Fatalf("new leader lists Alice's held slot %s as open", h.SlotID)
		}
	}
	if len(open) != 2 {
		t.Fatalf("open after failover: %v", ids(open))
	}
}

func TestSetPolicyThroughStore(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	ctx := context.Background()
	slots := demo("clinic-1", 2)
	if err := l.SeedSlots(ctx, slots); err != nil {
		t.Fatal(err)
	}
	if err := l.SetPolicy(ctx, 0); err != nil {
		t.Fatal(err)
	}
	for i, s := range slots {
		if _, err := l.Hold(ctx, "clinic-1", s.SlotID, "alice", fmt.Sprint(i)); err != nil {
			t.Fatalf("hold %d with one-hold rule off: %v", i, err)
		}
	}
	if d := c.converge(3 * time.Second); d.Policy != 0 {
		t.Fatalf("policy not replicated: %d", d.Policy)
	}
	if err := l.SeedPool(ctx, "clinic-1", "pool", "covid-vaccine", day, 10); err != nil {
		t.Fatal(err)
	}
	if err := l.SeedPool(ctx, "clinic-1", "pool", "covid-vaccine", day, 10); !errors.Is(err, booking.ErrBadRequest) {
		t.Fatalf("seeding an existing pool: want ErrBadRequest, got %v", err)
	}
}
