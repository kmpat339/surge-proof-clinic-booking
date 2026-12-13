package linearize

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
)

const E1, E2 = int64(1_000_000), int64(2_000_000) // receipt expiries

func hd(c int, slot, patient, key string, start, end int64, outcome string, exp int64) history.Op {
	return history.Op{Client: c, Op: history.OpHold, Clinic: "c1", Slot: slot, Patient: patient, Key: key,
		Start: start, End: end, Outcome: outcome, ExpiresAt: exp}
}

func op(c int, kind, slot, patient string, start, end int64, outcome string, exp int64) history.Op {
	return history.Op{Client: c, Op: kind, Clinic: "c1", Slot: slot, Patient: patient,
		Start: start, End: end, Outcome: outcome, ExpiresAt: exp}
}

func list(c int, start, end int64, open ...string) history.Op {
	return history.Op{Client: c, Op: history.OpList, Clinic: "c1", Start: start, End: end, Outcome: history.OK, Open: open}
}

func verdict(t *testing.T, ops []history.Op, pools map[string]int) porcupine.CheckResult {
	t.Helper()
	return Check(ops, pools, 10*time.Second).Verdict
}

func TestModel(t *testing.T) {
	cases := []struct {
		name  string
		ops   []history.Op
		pools map[string]int
		want  porcupine.CheckResult
	}{
		{"concurrent race, one winner", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			hd(1, "s", "b", "kb", 2, 12, history.SlotTaken, 0),
		}, nil, porcupine.Ok},
		{"two winners one after another", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			hd(1, "s", "b", "kb", 20, 30, history.OK, E2),
		}, nil, porcupine.Illegal},
		{"stale read after a completed hold", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			list(1, 20, 30, "s"),
		}, nil, porcupine.Illegal},
		{"read concurrent with the hold may see it open", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			list(1, 5, 30, "s"),
		}, nil, porcupine.Ok},
		{"unknown hold may have won", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.Unknown, 0),
			hd(1, "s", "b", "kb", 50, 60, history.SlotTaken, 0),
		}, nil, porcupine.Ok},
		{"retry gets the same receipt", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			hd(0, "s", "a", "ka", 20, 30, history.OK, E1),
		}, nil, porcupine.Ok},
		{"retry with a different receipt", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			hd(0, "s", "a", "ka", 20, 30, history.OK, E2),
		}, nil, porcupine.Illegal},
		{"release then someone else holds", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			op(0, history.OpRelease, "s", "a", 20, 30, history.OK, E1),
			hd(1, "s", "b", "kb", 40, 50, history.OK, E2),
		}, nil, porcupine.Ok},
		{"booking lost: confirmed, then someone else holds", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			op(0, history.OpConfirm, "s", "a", 20, 30, history.OK, E1),
			hd(1, "s", "b", "kb", 40, 50, history.OK, E2),
		}, nil, porcupine.Illegal},
		{"pool of 1 oversold", []history.Op{
			hd(0, "pool", "a", "ka", 0, 10, history.OK, E1),
			hd(1, "pool", "b", "kb", 20, 30, history.OK, E2),
		}, map[string]int{"c1/pool": 1}, porcupine.Illegal},
		{"pool of 2, two doses", []history.Op{
			hd(0, "pool", "a", "ka", 0, 10, history.OK, E1),
			hd(1, "pool", "b", "kb", 20, 30, history.OK, E2),
			hd(2, "pool", "c", "kc", 40, 50, history.SlotTaken, 0),
		}, map[string]int{"c1/pool": 2}, porcupine.Ok},
		{"slot not seeded yet, then seeded", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.NotFound, 0),
			hd(1, "s", "b", "kb", 20, 30, history.OK, E1),
		}, nil, porcupine.Ok},
		// B's first try had an unknown outcome: it was rejected and recorded
		// while A held the slot. After A releases, B's retry replays "taken".
		{"retry replays a recorded rejection", []history.Op{
			hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
			hd(1, "s", "b", "kb", 20, 25, history.Unknown, 0),
			op(0, history.OpRelease, "s", "a", 30, 40, history.OK, E1),
			hd(1, "s", "b", "kb", 50, 60, history.SlotTaken, 0),
		}, nil, porcupine.Ok},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := verdict(t, c.ops, c.pools); got != c.want {
				t.Fatalf("got %s, want %s", got, c.want)
			}
		})
	}
}

// Writing the visualization works (open the HTML in a browser to see it).
func TestVisualize(t *testing.T) {
	res := Check([]history.Op{
		hd(0, "s", "a", "ka", 0, 10, history.OK, E1),
		hd(1, "s", "b", "kb", 20, 30, history.OK, E2),
	}, nil, 5*time.Second)
	path := filepath.Join(t.TempDir(), "viz.html")
	if err := res.Visualize(path); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(path); err != nil || fi.Size() < 1000 {
		t.Fatalf("visualization not written: %v", err)
	}
}

// Requests the store shed ("busy") had no effect and are left out.
func TestBusyOpsAreDropped(t *testing.T) {
	ops := []history.Op{
		{Client: 1, Op: history.OpHold, Clinic: "c", Slot: "s", Patient: "a", Key: "k1", Start: 1, End: 2, Outcome: history.Busy},
		{Client: 2, Op: history.OpHold, Clinic: "c", Slot: "s", Patient: "b", Key: "k2", Start: 3, End: 4, Outcome: history.OK},
	}
	for _, o := range Operations(ops) {
		if in, ok := o.Input.(input); ok && in.Patient == "a" {
			t.Fatal("busy op was kept")
		}
	}
}
