// Package chaos runs the whole Raft slot store (client, HTTP, replica, fast
// path, Raft, WAL) under random faults while many clients book, and records
// every client operation. Tests then check the result: replicas must agree,
// invariants must hold, the history must pass every raftcheck rule, and (stage
// 13) the history must be linearizable.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Options configure a chaos run. Zero values get defaults.
type Options struct {
	Seed      int64
	Duration  time.Duration // how long clients book under faults (default 4s)
	Workers   int           // concurrent patients-in-a-loop (default 24)
	Clients   int           // Raft clients, i.e. booking servers (default 4)
	HotSlots  int           // slots per wave that everyone fights over (default 6)
	PoolDoses uint32        // doses in each wave's pool (default 10)
	Wave      time.Duration // a new wave of slots and a pool opens this often (default 250ms)
	NoFaults  bool          // run the same workload with no faults (a baseline)
	// SnapshotEntries > 0 makes every node snapshot that often (with tiny
	// WAL segments and almost no log kept below a snapshot), so restarted
	// and lagging nodes recover through snapshots.
	SnapshotEntries int
	// Groups > 1 runs Multi-Raft; Clinics spreads the waves over that many
	// clinics (default 1; with several groups, use several clinics so every
	// group gets traffic).
	Groups, Clinics int
}

// Result is what a run produced.
type Result struct {
	HistoryPath string
	Ops         []history.Op
	Final       booking.Dump
	Faults      []string // what was injected, in order
	Outcomes    map[string]int
	// Snapshots taken by state machines and installed by followers.
	SnapshotsTaken, SnapshotsInstalled uint64
}

// wave is the slots and pool currently open, all in one clinic.
type wave struct {
	clinic  string
	targets []string
}

// Run executes one chaos run. It fails t if the cluster cannot recover.
func Run(t testing.TB, o Options) Result {
	t.Helper()
	if o.Duration == 0 {
		o.Duration = 4 * time.Second
	}
	if o.Workers == 0 {
		o.Workers = 24
	}
	if o.Clients == 0 {
		o.Clients = 4
	}
	if o.HotSlots == 0 {
		o.HotSlots = 6
	}
	if o.PoolDoses == 0 {
		o.PoolDoses = 10
	}
	if o.Wave == 0 {
		o.Wave = 250 * time.Millisecond
	}
	if o.Clinics == 0 {
		o.Clinics = 1
	}
	lo := localcluster.Options{Groups: o.Groups}
	if o.SnapshotEntries > 0 {
		lo.Replica.SnapshotEntries = o.SnapshotEntries
		lo.SnapshotKeep, lo.SegmentBytes = 4, 16<<10
	}
	lc := localcluster.Start(t, lo)
	lc.Net.SetDelay(0, 2*time.Millisecond)
	lc.Leader(5 * time.Second)

	var clients []*client.Client
	for i := 0; i < o.Clients; i++ {
		c, err := client.New(client.Config{Nodes: lc.Addrs(), AttemptTimeout: 300 * time.Millisecond,
			MaxRetryTime: 2 * time.Second, BackoffBase: 10 * time.Millisecond, BackoffMax: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	// Slots open in waves (like a clinic releasing more appointments), so
	// holds and confirms keep happening throughout the faults instead of the
	// first few slots selling out and everything after being a rejection.
	var current atomic.Pointer[wave]
	openWave := func(n int) error {
		clinic := fmt.Sprintf("c%d", n%o.Clinics+1)
		seed := wire.SeedRequest{Pools: []wire.Pool{{ClinicID: clinic, PoolID: fmt.Sprintf("w%d-pool", n), Type: "covid", Total: o.PoolDoses}}}
		targets := []string{seed.Pools[0].PoolID}
		for i := 0; i < o.HotSlots; i++ {
			id := fmt.Sprintf("w%d-s%d", n, i)
			seed.Slots = append(seed.Slots, wire.Slot{ClinicID: clinic, SlotID: id, Type: "covid"})
			targets = append(targets, id)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err := clients[0].Seed(ctx, seed)
		current.Store(&wave{clinic: clinic, targets: targets}) // even if the outcome is unknown: then clients may see not_found
		return err
	}
	if err := openWave(0); err != nil {
		t.Fatalf("seed: %v", err)
	}

	res := Result{HistoryPath: filepath.Join(t.TempDir(), fmt.Sprintf("chaos-%d.jsonl", o.Seed)), Outcomes: map[string]int{}}
	hw, err := history.Create(res.HistoryPath)
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var seq atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk := time.NewTicker(o.Wave)
		defer tk.Stop()
		for n := 1; ; n++ {
			select {
			case <-stop:
				return
			case <-tk.C:
				openWave(n)
			}
		}
	}()
	for w := 0; w < o.Workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(o.Seed*1000 + int64(w)))
			cl := clients[w%len(clients)]
			wk := worker{id: w, cl: cl, hw: hw, rng: rng}
			for {
				select {
				case <-stop:
					return
				default:
				}
				wk.flow(fmt.Sprintf("p%d-%d", w, seq.Add(1)), current.Load())
			}
		}(w)
	}

	if !o.NoFaults {
		res.Faults = injectFaults(lc, o.Seed, o.Duration)
	} else {
		time.Sleep(o.Duration)
	}
	close(stop)
	wg.Wait()
	if err := hw.Close(); err != nil {
		t.Fatal(err)
	}

	// Recover: heal, restart everything, let the replicas converge.
	lc.Net.Heal()
	lc.Net.SetDropRate(0)
	lc.Net.SetDelay(0, 0)
	for _, id := range lc.IDs {
		if lc.Replica(id) == nil {
			lc.Restart(id)
		}
	}
	lc.Leader(10 * time.Second)
	// A write through the new leader makes sure everything before it is committed.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := clients[0].Seed(ctx, wire.SeedRequest{Slots: []wire.Slot{{ClinicID: "c-final", SlotID: fmt.Sprint(o.Seed), Type: "x"}}}); err != nil {
		t.Fatalf("cluster did not recover: %v", err)
	}
	res.Final = lc.Converge(15 * time.Second)
	res.SnapshotsTaken, _, res.SnapshotsInstalled = lc.SnapshotCounts()

	ops, err := history.ReadFiles(res.HistoryPath)
	if err != nil {
		t.Fatal(err)
	}
	res.Ops = ops
	for _, op := range ops {
		res.Outcomes[op.Op+":"+op.Outcome]++
	}
	return res
}

// worker is one simulated patient session at a time.
type worker struct {
	id  int
	cl  *client.Client
	hw  *history.Writer
	rng *rand.Rand
}

func (w *worker) record(op, clinic, slot, patient, key string, start int64, err error, exp time.Time, open []string) {
	o := history.Op{Client: w.id, Op: op, Clinic: clinic, Slot: slot, Patient: patient, Key: key,
		Start: start, End: history.Now(), Outcome: Outcome(err), Open: open}
	if !exp.IsZero() {
		o.ExpiresAt = exp.UnixNano()
	}
	w.hw.Add(o)
}

// flow: maybe browse, hold a hot slot or a dose, then confirm, release or
// walk away. A hold with an unknown outcome is retried once with the SAME key,
// like a patient clicking again.
func (w *worker) flow(patient string, wv *wave) {
	ctx := context.Background()
	clinic, targets := wv.clinic, wv.targets
	if w.rng.Intn(5) == 0 {
		start := history.Now()
		slots, err := w.cl.ListOpen(ctx, clinic, "covid")
		var ids []string
		for _, s := range slots {
			ids = append(ids, s.SlotID)
		}
		w.record(history.OpList, clinic, "", "", "", start, err, time.Time{}, ids)
	}
	target := targets[w.rng.Intn(len(targets))]
	key := fmt.Sprintf("%s-k", patient)
	start := history.Now()
	h, err := w.cl.Hold(ctx, clinic, target, patient, key)
	w.record(history.OpHold, clinic, target, patient, key, start, err, h.ExpiresAt, nil)
	if errors.Is(err, client.ErrUnavailable) {
		start = history.Now()
		h, err = w.cl.Hold(ctx, clinic, target, patient, key)
		w.record(history.OpHold, clinic, target, patient, key, start, err, h.ExpiresAt, nil)
	}
	if err != nil {
		return
	}
	switch r := w.rng.Intn(10); {
	case r < 7:
		start = history.Now()
		err = w.cl.Confirm(ctx, h)
		w.record(history.OpConfirm, clinic, target, patient, "", start, err, h.ExpiresAt, nil)
		if errors.Is(err, client.ErrUnavailable) { // confirm is safe to retry
			start = history.Now()
			err = w.cl.Confirm(ctx, h)
			w.record(history.OpConfirm, clinic, target, patient, "", start, err, h.ExpiresAt, nil)
		}
	case r < 9:
		start = history.Now()
		err = w.cl.Release(ctx, h)
		w.record(history.OpRelease, clinic, target, patient, "", start, err, h.ExpiresAt, nil)
	default:
		// walk away; the hold expires on its own (after 5 minutes)
	}
}

// Outcome maps a store error to a history outcome.
func Outcome(err error) string {
	switch {
	case err == nil:
		return history.OK
	case errors.Is(err, slotstore.ErrSlotTaken):
		return history.SlotTaken
	case errors.Is(err, slotstore.ErrPatientHasHold):
		return history.PatientHasHold
	case errors.Is(err, slotstore.ErrHoldExpired):
		return history.HoldExpired
	case errors.Is(err, slotstore.ErrNotFound):
		return history.NotFound
	case errors.Is(err, client.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return history.Unknown
	}
	return history.Error
}

// injectFaults applies random faults for d, keeping a majority of nodes
// running (but not necessarily connected).
func injectFaults(lc *localcluster.Cluster, seed int64, d time.Duration) []string {
	rng := rand.New(rand.NewSource(seed))
	var log []string
	down := map[string]bool{}
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(100+rng.Intn(200)) * time.Millisecond)
		id := lc.IDs[rng.Intn(len(lc.IDs))]
		switch rng.Intn(7) {
		case 0:
			if len(down) == 0 {
				lc.Kill(id)
				down[id] = true
				log = append(log, "kill "+id)
			}
		case 1:
			for n := range down {
				lc.Restart(n)
				delete(down, n)
				log = append(log, "restart "+n)
			}
		case 2:
			lc.Net.Isolate(id)
			log = append(log, "isolate "+id)
		case 3:
			lc.Net.Heal()
			log = append(log, "heal")
		case 4:
			p := float64(rng.Intn(6)) / 100
			lc.Net.SetDropRate(p)
			log = append(log, fmt.Sprintf("drop %.0f%%", p*100))
		case 5:
			mx := time.Duration(rng.Intn(11)) * time.Millisecond
			lc.Net.SetDelay(0, mx)
			log = append(log, fmt.Sprintf("delay 0-%v", mx))
		case 6:
			// A planned handover in the middle of the traffic. The old leader
			// gives up its lease first; the history checks prove no read or
			// fast-path answer slipped through on a stale lease.
			for _, n := range lc.IDs {
				if r := lc.Replica(n); r != nil && r.Node().Status().Role == core.Leader {
					ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
					err := r.Node().TransferLeadership(ctx, id)
					cancel()
					log = append(log, fmt.Sprintf("transfer %s->%s (%v)", n, id, err))
					break
				}
			}
		}
	}
	return log
}
