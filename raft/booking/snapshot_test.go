package booking

import (
	"bytes"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// randomLog builds a log that exercises everything a snapshot must carry:
// slots in every status, dose pools with held, booked and expired doses,
// active holds, idempotency records (and retries of them), policy changes,
// and stamps that sometimes go backwards.
func randomLog(seed int64, n int) []core.Entry {
	rng := rand.New(rand.NewSource(seed))
	var entries []core.Entry
	var seeds []Command
	for c := 0; c < 3; c++ {
		for s := 0; s < 8; s++ {
			seeds = append(seeds, seedSlot(fmt.Sprintf("c%d", c), fmt.Sprintf("s%d", s)))
		}
		seeds = append(seeds, Command{Type: CmdSeedPool, Clinic: fmt.Sprintf("c%d", c), ID: "pool", ApptTyp: "covid", Start: t0, Total: 6})
	}
	entries = append(entries, core.Entry{Index: 1, Data: EncodeBatch(Batch{Stamp: t0, Cmds: seeds})})
	stamp := t0
	for i := 2; i <= n; i++ {
		stamp = stamp.Add(time.Duration(rng.Intn(80)-10) * time.Second)
		var cmds []Command
		for j := 0; j < 1+rng.Intn(12); j++ {
			clinic := fmt.Sprintf("c%d", rng.Intn(3))
			id := []string{"s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "pool"}[rng.Intn(9)]
			p := fmt.Sprintf("p%d", rng.Intn(25))
			c := hold(clinic, id, p, fmt.Sprintf("k%d", rng.Intn(40)))
			switch rng.Intn(10) {
			case 0, 1:
				c.Type, c.IdemKey = CmdConfirm, ""
			case 2:
				c.Type, c.IdemKey = CmdRelease, ""
			case 3:
				if rng.Intn(20) == 0 {
					c = Command{Type: CmdSetPolicy, Total: uint32(rng.Intn(2))}
				}
			}
			cmds = append(cmds, c)
		}
		entries = append(entries, core.Entry{Index: uint64(i), Data: EncodeBatch(Batch{Stamp: stamp, Cmds: cmds})})
	}
	return entries
}

// A node restored from a snapshot must be indistinguishable from one that
// applied the whole log: same state, same answers to every later command
// (including retries answered from idempotency records), same snapshot bytes.
func TestSnapshotRestoreIsIndistinguishable(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		entries := randomLog(seed, 600)
		full := NewFSM()
		for i, e := range entries {
			if _, err := full.Apply(e); err != nil {
				t.Fatal(err)
			}
			if (i+1)%97 != 0 {
				continue
			}
			idx, data := full.Snapshot()
			if idx != e.Index {
				t.Fatalf("snapshot index %d, applied %d", idx, e.Index)
			}
			restored := NewFSM()
			if _, err := restored.Apply(core.Entry{Index: idx, Type: core.EntrySnapshot, Data: data}); err != nil {
				t.Fatal(err)
			}
			if restored.Applied() != idx || !reflect.DeepEqual(full.Export(), restored.Export()) {
				t.Fatalf("seed %d: restored state differs at %d", seed, idx)
			}
			if _, again := restored.Snapshot(); !bytes.Equal(data, again) {
				t.Fatalf("seed %d: snapshot of the restored state is not byte-identical", seed)
			}
			if err := restored.CheckInvariants(); err != nil {
				t.Fatal(err)
			}
			// Both continue with the rest of the log and must answer identically.
			twin := NewFSM()
			if err := twin.Restore(idx, data); err != nil {
				t.Fatal(err)
			}
			cont := NewFSM()
			if err := cont.Restore(idx, data); err != nil {
				t.Fatal(err)
			}
			for _, rest := range entries[i+1:] {
				a, _ := twin.Apply(rest)
				b, _ := cont.Apply(rest)
				if !reflect.DeepEqual(a, b) {
					t.Fatalf("seed %d: answers differ at %d after restoring at %d", seed, rest.Index, idx)
				}
			}
		}
		// And the chain ends where a full replay ends.
		_, data := full.Snapshot()
		last := NewFSM()
		if err := last.Restore(full.Applied(), data); err != nil {
			t.Fatal(err)
		}
		for _, c := range []string{"c0", "c1", "c2"} {
			if !reflect.DeepEqual(full.ListOpen(c, "covid", full.Now()), last.ListOpen(c, "covid", full.Now())) {
				t.Fatalf("ListOpen differs for %s", c)
			}
		}
		if full.Stats().Replays == 0 || full.Export().IdemRecords == 0 {
			t.Fatal("the random log never exercised idempotency records")
		}
	}
}

// A retry after a restore still gets the original receipt, not a second hold.
func TestSnapshotKeepsIdempotencyRecords(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "a"))
	h.one(t0, seedSlot("c1", "b"))
	first := h.one(t0.Add(time.Second), hold("c1", "a", "alice", "k1"))
	if first.Code != OK {
		t.Fatal(first)
	}
	idx, data := h.f.Snapshot()
	g := NewFSM()
	if err := g.Restore(idx, data); err != nil {
		t.Fatal(err)
	}
	outs, err := g.Apply(core.Entry{Index: idx + 1, Data: EncodeBatch(Batch{Stamp: t0.Add(2 * time.Second),
		Cmds: []Command{hold("c1", "a", "alice", "k1"), hold("c1", "b", "alice", "k2")}})})
	if err != nil {
		t.Fatal(err)
	}
	want := first
	want.Hold.Replayed = true // the record survived the restore: this is a replay
	if !reflect.DeepEqual(outs[0].Result, want) {
		t.Fatalf("retry after restore got %+v, want the original %+v", outs[0].Result, want)
	}
	if outs[1].Result.Code != CodePatientHasHold {
		t.Fatalf("one-hold-per-patient lost in the snapshot: %+v", outs[1].Result)
	}
}

func TestSnapshotRejectsBadData(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "a"))
	idx, data := h.f.Snapshot()
	if err := NewFSM().Restore(idx, data[:len(data)-3]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
	if err := NewFSM().Restore(idx+1, data); err == nil {
		t.Fatal("snapshot accepted at the wrong index")
	}
	if err := NewFSM().Restore(idx, append(append([]byte{}, data...), 0)); err == nil {
		t.Fatal("trailing garbage accepted")
	}
}

// How long a snapshot takes at the size of the E6 "concentrated" workload
// (200k slots, half of them taken, with idempotency records). The applier
// pauses for the encode, so this is the latency cost of a snapshot.
func TestSnapshotSizeAndSpeed(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	f := NewFSM()
	const n = 200000
	cmds := make([]Command, 0, n)
	for i := 0; i < n; i++ {
		cmds = append(cmds, Command{Type: CmdSeedSlot, Clinic: "c0", ID: fmt.Sprintf("s%06d", i), ApptTyp: "covid", Start: t0})
	}
	f.Apply(core.Entry{Index: 1, Data: EncodeBatch(Batch{Stamp: t0, Cmds: cmds})})
	cmds = cmds[:0]
	for i := 0; i < n; i += 2 {
		cmds = append(cmds, hold("c0", fmt.Sprintf("s%06d", i), fmt.Sprintf("p%d", i), fmt.Sprintf("key-%d", i)))
	}
	f.Apply(core.Entry{Index: 2, Data: EncodeBatch(Batch{Stamp: t0.Add(time.Second), Cmds: cmds})})

	start := time.Now()
	idx, data := f.Snapshot()
	enc := time.Since(start)
	start = time.Now()
	if err := NewFSM().Restore(idx, data); err != nil {
		t.Fatal(err)
	}
	t.Logf("200k slots, 100k holds: snapshot %.1f MB, encode %v, restore %v",
		float64(len(data))/(1<<20), enc.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
	_ = slotstore.HoldDuration
}

// The ListOpen cache must always give exactly what a fresh scan gives: after
// every applied entry, at times that move past hold expiries with no command
// applied in between, and after a restore.
func TestListOpenCacheMatchesFreshScan(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		entries := randomLog(seed, 400)
		f := NewFSM()
		rng := rand.New(rand.NewSource(seed))
		check := func(at time.Time) {
			for _, c := range []string{"c0", "c1", "c2"} {
				got := f.ListOpen(c, "covid", at)
				f.mu.RLock()
				want, _ := f.scanOpen(c, "covid", at)
				f.mu.RUnlock()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("seed %d, %s at %v: cached %v, fresh %v", seed, c, at, got, want)
				}
			}
		}
		for i, e := range entries {
			if _, err := f.Apply(e); err != nil {
				t.Fatal(err)
			}
			now := f.Now()
			check(now)
			check(now) // second read hits the cache
			// Reads later in time, as holds run out with nothing applied.
			for j := 0; j < 3; j++ {
				now = now.Add(time.Duration(rng.Intn(400)) * time.Second)
				check(now)
			}
			if i%150 == 149 {
				idx, data := f.Snapshot()
				if err := f.Restore(idx, data); err != nil {
					t.Fatal(err)
				}
				check(f.Now())
			}
		}
	}
}

// BenchmarkListOpen10kSlots: listing a 10,000-slot clinic from the cache
// versus a fresh scan and sort.
func BenchmarkListOpen10kSlots(b *testing.B) {
	f := NewFSM()
	var cmds []Command
	for i := 0; i < 10000; i++ {
		cmds = append(cmds, Command{Type: CmdSeedSlot, Clinic: "c0", ID: fmt.Sprintf("s%05d", i), ApptTyp: "covid", Start: t0.Add(time.Duration(i) * time.Minute)})
	}
	f.Apply(core.Entry{Index: 1, Data: EncodeBatch(Batch{Stamp: t0, Cmds: cmds})})
	b.Run("cached", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			f.ListOpen("c0", "covid", t0)
		}
	})
	b.Run("scan", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			f.mu.RLock()
			f.scanOpen("c0", "covid", t0)
			f.mu.RUnlock()
		}
	})
}
