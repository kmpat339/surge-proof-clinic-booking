package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/check"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

func outcome(err error) string {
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
	case errors.Is(err, client.ErrUnavailable):
		return history.Unknown
	}
	return history.Error
}

// End to end: 60 patients compete for 20 slots and a 10-dose pool through the
// real client while the leader is killed; every op is recorded; raftcheck must
// pass. Then a forged "confirmed" line must make it fail.
func TestRaftcheckEndToEnd(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	leader := lc.Leader(3 * time.Second)
	cl, err := client.New(client.Config{Nodes: lc.Addrs()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	seed := wire.SeedRequest{Pools: []wire.Pool{{ClinicID: "c1", PoolID: "pool", Type: "covid", Total: 10}}}
	for i := 0; i < 20; i++ {
		seed.Slots = append(seed.Slots, wire.Slot{ClinicID: "c1", SlotID: fmt.Sprintf("s%02d", i), Type: "covid"})
	}
	if err := cl.Seed(ctx, seed); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	histPath := filepath.Join(dir, "history.jsonl")
	hw, err := history.Create(histPath)
	if err != nil {
		t.Fatal(err)
	}
	record := func(client int, op, slot, patient string, start time.Time, err error, exp time.Time) {
		o := history.Op{Client: client, Op: op, Clinic: "c1", Slot: slot, Patient: patient,
			Start: start.UnixNano(), End: time.Now().UnixNano(), Outcome: outcome(err)}
		if !exp.IsZero() {
			o.ExpiresAt = exp.UnixNano()
		}
		hw.Add(o)
	}
	var wg sync.WaitGroup
	for p := 0; p < 60; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			patient := fmt.Sprintf("p%02d", p)
			target := fmt.Sprintf("s%02d", p%20)
			if p%3 == 0 {
				target = "pool"
			}
			time.Sleep(time.Duration(p%15) * 5 * time.Millisecond)
			start := time.Now()
			h, err := cl.Hold(ctx, "c1", target, patient, "k")
			record(p, history.OpHold, target, patient, start, err, h.ExpiresAt)
			if err != nil {
				return
			}
			start = time.Now()
			err = cl.Confirm(ctx, h)
			record(p, history.OpConfirm, target, patient, start, err, h.ExpiresAt)
		}(p)
	}
	time.Sleep(30 * time.Millisecond)
	lc.Kill(leader)
	wg.Wait()
	lc.Restart(leader)
	if err := hw.Close(); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	reportPath := filepath.Join(dir, "report.json")
	code := run([]string{"-nodes", strings.Join(lc.Addrs(), ","), "-history", histPath, "-out", reportPath, "-wait", "10s"}, &stdout, &stderr)
	t.Logf("raftcheck output:\n%s%s", stdout.String(), stderr.String())
	if code != 0 {
		t.Fatalf("raftcheck exit %d", code)
	}
	var rep check.Report
	b, _ := os.ReadFile(reportPath)
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	if !rep.Pass || rep.Replicas != 3 || !rep.ReplicasAgree || rep.ConfirmedBookings != 30 || rep.Linearizable != "ok" {
		t.Fatalf("report: %+v", rep)
	}

	// Forge a lie in the history: a patient "confirmed" a slot they never got.
	f, _ := os.OpenFile(histPath, os.O_APPEND|os.O_WRONLY, 0o644)
	forged, _ := json.Marshal(history.Op{Op: history.OpConfirm, Clinic: "c1", Slot: "s00", Patient: "mallory", Outcome: history.OK})
	f.Write(append(forged, '\n'))
	f.Close()
	stdout.Reset()
	if code := run([]string{"-nodes", strings.Join(lc.Addrs(), ","), "-history", histPath}, &stdout, &stderr); code != 1 {
		t.Fatalf("forged history: exit %d, want 1\n%s", code, stdout.String())
	}
	if !strings.Contains(stdout.String(), "mallory") || !strings.Contains(stdout.String(), "FAIL") {
		t.Fatalf("report does not name the violation:\n%s", stdout.String())
	}
}

func TestRaftcheckFromStateFile(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state.json")
	os.WriteFile(state, []byte(`{"Slots":[{"Clinic":"c1","ID":"s1","Status":"booked","HeldBy":"alice"}],"Pools":[]}`), 0o644)
	var out, errb bytes.Buffer
	if code := run([]string{"-state", state}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s%s", code, out.String(), errb.String())
	}
	if code := run(nil, &out, &errb); code != 2 {
		t.Fatalf("no input: exit %d, want 2", code)
	}
}
