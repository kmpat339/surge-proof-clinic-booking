package loadgen

import (
	"bytes"
	"context"
	"encoding/csv"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/check"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

func TestMixParsing(t *testing.T) {
	m, err := ParseMix("browse=70,hold=15,confirm=10,release=5")
	if err != nil || m != (Mix{70, 15, 10, 5}) {
		t.Fatalf("%+v %v", m, err)
	}
	for _, bad := range []string{"", "hold=x", "fly=3", "hold=-1"} {
		if _, err := ParseMix(bad); err == nil {
			t.Fatalf("ParseMix(%q) should fail", bad)
		}
	}
}

func TestDatasetIsDeterministic(t *testing.T) {
	a, _ := DefaultDataset(Spread, "r1")
	b, _ := DefaultDataset(Spread, "r1")
	if a.Size() != 10000 || a.Slots()[1234] != b.Slots()[1234] {
		t.Fatal("same run id must give the same slots")
	}
	c, _ := DefaultDataset(Concentrated, "r1")
	if c.Clinics != 1 {
		t.Fatalf("concentrated must be one clinic (one DynamoDB partition key), got %d", c.Clinics)
	}
}

// Closed-loop step load against a real (in-process) Raft cluster: stages run,
// numbers are filled in, the CSV parses, and the recorded history passes the
// correctness check.
func TestClosedLoopAgainstRaft(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	lc.Leader(3 * time.Second)
	tgt, err := NewRaftTarget(lc.Addrs())
	if err != nil {
		t.Fatal(err)
	}
	// Enough slots that a fast machine cannot sell out before the last stage
	// (every stage must still grant holds).
	ds := Dataset{RunID: "t1", Workload: Concentrated, Clinics: 1, SlotsPerClinic: 60000}
	ctx := context.Background()
	if err := tgt.Seed(ctx, ds); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(t.TempDir(), "h.jsonl")
	hw, err := history.Create(histPath)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := Run(ctx, Config{Data: ds, Mix: DefaultMix(Concentrated), Workers: []int{4, 16},
		Stage: 1500 * time.Millisecond, Warmup: 300 * time.Millisecond, History: hw}, tgt)
	hw.Close()
	if err != nil {
		t.Fatal(err)
	}
	rep.Target = tgt.Name()
	if len(rep.Stages) != 2 || rep.MaxSustainable == nil {
		t.Fatalf("report: %+v", rep)
	}
	for _, s := range rep.Stages {
		if s.Throughput <= 0 || s.HoldsPerSec <= 0 || s.All.P95 <= 0 || s.ErrorRate != 0 {
			t.Fatalf("stage %d numbers: %+v", s.Stage, s)
		}
	}
	var buf bytes.Buffer
	if err := rep.WriteCSV(&buf); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&buf).ReadAll()
	if err != nil || len(rows) < 1+2*2 || rows[0][0] != "target" {
		t.Fatalf("csv: %d rows, %v", len(rows), err)
	}

	ops, _ := history.ReadFiles(histPath)
	d := lc.Converge(5 * time.Second)
	var cr check.Report
	check.State(&cr, d)
	check.History(&cr, d, ops)
	check.Finish(&cr)
	if !cr.Pass || cr.ConfirmedBookings == 0 {
		t.Fatalf("history check: %+v", cr)
	}
	rep.Print(&buf)
	t.Logf("\n%s", buf.String()[strings.Index(buf.String(), "target="):])
}

// The stop rule ends a step-load run as soon as a stage breaks the SLO, and
// then reports no "max sustainable" stage.
func TestStopsWhenSLOBreaks(t *testing.T) {
	tgt := NewMemTarget()
	ds := Dataset{RunID: "t2", Workload: Spread, Clinics: 10, SlotsPerClinic: 50}
	tgt.Seed(context.Background(), ds)
	rep, err := Run(context.Background(), Config{Data: ds, Mix: DefaultMix(Spread), Workers: []int{2, 4, 8},
		Stage: 300 * time.Millisecond, SLOP95: time.Nanosecond}, tgt)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Stages) != 1 || rep.MaxSustainable != nil || !strings.Contains(rep.StopReason, "SLO") {
		t.Fatalf("stages=%d max=%v stop=%q", len(rep.Stages), rep.MaxSustainable, rep.StopReason)
	}
}

// Open loop sends at the scheduled rate whatever the latency is; a slow store
// shows up as latency, not as a lower request rate.
func TestOpenLoopMeasuresFromSchedule(t *testing.T) {
	slow := &slowStore{delay: 20 * time.Millisecond}
	rep, err := Run(context.Background(), Config{Data: Dataset{RunID: "t3", Workload: HotSlot, Clinics: 1, SlotsPerClinic: 1},
		Mix: Mix{Hold: 100}, Rates: []int{200}, Stage: time.Second, Warmup: 200 * time.Millisecond}, slow)
	if err != nil {
		t.Fatal(err)
	}
	s := rep.Stages[0]
	if s.Throughput < 150 || s.Throughput > 250 {
		t.Fatalf("open loop sent %.0f req/s, want about 200", s.Throughput)
	}
	if s.All.P50 < 20*time.Millisecond {
		t.Fatalf("p50 %v is below the store's 20ms delay", s.All.P50)
	}
}

type slowStore struct{ delay time.Duration }

func (s *slowStore) Hold(ctx context.Context, c, sl, p, k string) (slotstore.Hold, error) {
	time.Sleep(s.delay)
	return slotstore.Hold{}, slotstore.ErrSlotTaken
}
func (s *slowStore) Confirm(context.Context, slotstore.Hold) error { return nil }
func (s *slowStore) Release(context.Context, slotstore.Hold) error { return nil }
func (s *slowStore) ListOpen(context.Context, string, string) ([]slotstore.Slot, error) {
	return nil, nil
}

// The API target speaks the booking API's JSON and error codes (checked
// against a stand-in server with the same routes as src/api).
func TestAPITargetProtocol(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && r.URL.Path == "/holds":
			if r.Header.Get("Idempotency-Key") == "" {
				w.WriteHeader(400)
				return
			}
			if strings.Contains(readAll(r), `"slot_id":"taken"`) {
				w.WriteHeader(409)
				w.Write([]byte(`{"error":"slot_taken"}`))
				return
			}
			w.WriteHeader(201)
			w.Write([]byte(`{"clinic_id":"c","slot_id":"s","patient_id":"p","expires_at":"2026-12-14T09:05:00Z"}`))
		case r.URL.Path == "/holds/confirm":
			w.Write([]byte(`{"status":"booked"}`))
		case r.URL.Path == "/holds/release":
			w.WriteHeader(410)
			w.Write([]byte(`{"error":"hold_expired"}`))
		case r.URL.Path == "/clinics/c/slots":
			w.Write([]byte(`[{"clinic_id":"c","slot_id":"s","type":"covid-vaccine","start":"2026-12-14T09:00:00Z","status":"free"}]`))
		default:
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	api := NewAPITarget(srv.URL)
	ctx := context.Background()
	h, err := api.Hold(ctx, "c", "s", "p", "k")
	if err != nil || h.ExpiresAt.IsZero() {
		t.Fatalf("hold: %+v %v", h, err)
	}
	if _, err := api.Hold(ctx, "c", "taken", "p", "k"); Outcome(err) != OutSlotTaken {
		t.Fatalf("taken: %v", err)
	}
	if err := api.Confirm(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := api.Release(ctx, h); Outcome(err) != OutHoldExpired {
		t.Fatalf("release: %v", err)
	}
	if sl, err := api.ListOpen(ctx, "c", ApptType); err != nil || len(sl) != 1 {
		t.Fatalf("list: %v %v", sl, err)
	}
	srv.Close()
	if _, err := api.Hold(ctx, "c", "s", "p", "k"); Outcome(err) != OutUnknown {
		t.Fatalf("server down should be an unknown outcome, got %v", err)
	}
}

func readAll(r *http.Request) string {
	var b bytes.Buffer
	b.ReadFrom(r.Body)
	return b.String()
}

func TestParseFault(t *testing.T) {
	f, err := ParseFault("kill-leader@30s")
	if err != nil || f.Kind != KillLeader || f.At != 30*time.Second {
		t.Fatalf("%+v %v", f, err)
	}
	for _, bad := range []string{"kill-leader", "explode@3s", "heal@soon"} {
		if _, err := ParseFault(bad); err == nil {
			t.Fatalf("ParseFault(%q) should fail", bad)
		}
	}
}

// R1 in miniature: crash the leader mid-run. The report must name the node,
// show a new leader in a higher term, measure a real failover pause, and the
// history must still pass the correctness check.
func TestKillLeaderMidRun(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	old := lc.Leader(3 * time.Second)
	tgt, _ := NewRaftTarget(lc.Addrs())
	inj, _ := NewRaftInjector(lc.Addrs())
	ds := Dataset{RunID: "f1", Workload: Concentrated, Clinics: 1, SlotsPerClinic: 20000}
	ctx := context.Background()
	if err := tgt.Seed(ctx, ds); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(t.TempDir(), "h.jsonl")
	hw, _ := history.Create(histPath)
	rep, err := Run(ctx, Config{Data: ds, Mix: DefaultMix(Concentrated), Workers: []int{16}, Stage: 4 * time.Second,
		Faults: []Fault{{At: 1500 * time.Millisecond, Kind: KillLeader}}, Injector: inj, History: hw}, tgt)
	hw.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 1 {
		t.Fatalf("faults: %+v", rep.Faults)
	}
	f := rep.Faults[0]
	if f.Event.Err != "" || f.Event.Node != old {
		t.Fatalf("fault event %+v, leader was %s", f.Event, old)
	}
	if f.LongestWriteGap < 0.05 || f.LongestWriteGap > 3 || f.WritesResumed < 0 || f.PreWritesPerSec <= 0 {
		t.Fatalf("recovery numbers: %+v", f)
	}
	var newLeader LeaderChange
	for _, l := range rep.Leaders {
		if l.Leader != "" && l.Leader != old {
			newLeader = l
		}
	}
	if newLeader.Leader == "" || newLeader.Term <= f.Event.Term {
		t.Fatalf("no new leader in a higher term: %+v", rep.Leaders)
	}
	if len(rep.TimeSeries) < 3 {
		t.Fatalf("time series has %d seconds", len(rep.TimeSeries))
	}
	var buf bytes.Buffer
	if err := rep.WriteTimeSeriesCSV(&buf); err != nil || !strings.Contains(buf.String(), "kill-leader "+old) {
		t.Fatalf("time series CSV missing the event: %v\n%s", err, buf.String())
	}
	lc.Restart(old)
	ops, _ := history.ReadFiles(histPath)
	d := lc.Converge(5 * time.Second)
	var cr check.Report
	check.State(&cr, d)
	check.History(&cr, d, ops)
	check.Finish(&cr)
	if !cr.Pass {
		t.Fatalf("history check after leader crash: %+v", cr)
	}
	buf.Reset()
	rep.PrintFaults(&buf)
	t.Logf("\n%s", buf.String())
}

// R3 in miniature: isolate the leader, then heal. The isolated leader steps
// down, a new one takes over, and healing does not disrupt it.
func TestIsolateLeaderThenHeal(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	old := lc.Leader(3 * time.Second)
	tgt, _ := NewRaftTarget(lc.Addrs())
	inj, _ := NewRaftInjector(lc.Addrs())
	ds := Dataset{RunID: "f3", Workload: Concentrated, Clinics: 1, SlotsPerClinic: 20000}
	if err := tgt.Seed(context.Background(), ds); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(context.Background(), Config{Data: ds, Mix: DefaultMix(Concentrated), Workers: []int{16},
		Stage: 4 * time.Second, Injector: inj,
		Faults: []Fault{{At: time.Second, Kind: IsolateLeader}, {At: 2500 * time.Millisecond, Kind: Heal}}}, tgt)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Faults) != 2 || rep.Faults[0].Event.Node != old || rep.Faults[1].Event.Err != "" {
		t.Fatalf("faults: %+v", rep.Faults)
	}
	final := rep.Leaders[len(rep.Leaders)-1]
	if final.Leader == old || final.Leader == "" {
		t.Fatalf("leader after isolate+heal: %+v (isolated %s)", rep.Leaders, old)
	}
	if rep.Faults[1].LongestWriteGap > 0.5 {
		t.Fatalf("healing disrupted writes for %.2fs", rep.Faults[1].LongestWriteGap)
	}
}

// A planned leader change: the leader hands over with TimeoutNow, so writes
// pause for far less than an election timeout, and the history stays correct.
func TestTransferLeaderMidRun(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	old := lc.Leader(3 * time.Second)
	tgt, _ := NewRaftTarget(lc.Addrs())
	inj, _ := NewRaftInjector(lc.Addrs())
	ds := Dataset{RunID: "f4", Workload: Concentrated, Clinics: 1, SlotsPerClinic: 40000}
	ctx := context.Background()
	if err := tgt.Seed(ctx, ds); err != nil {
		t.Fatal(err)
	}
	histPath := filepath.Join(t.TempDir(), "h.jsonl")
	hw, _ := history.Create(histPath)
	rep, err := Run(ctx, Config{Data: ds, Mix: DefaultMix(Concentrated), Workers: []int{16}, Stage: 3 * time.Second,
		Faults: []Fault{{At: 1200 * time.Millisecond, Kind: TransferLeader}}, Injector: inj, History: hw}, tgt)
	hw.Close()
	if err != nil {
		t.Fatal(err)
	}
	f := rep.Faults[0]
	if f.Event.Err != "" || f.Event.Node != old {
		t.Fatalf("fault event %+v, leader was %s", f.Event, old)
	}
	// The localcluster election timeout is 200 ms; a transfer must beat it.
	if f.LongestWriteGap >= 0.2 {
		t.Fatalf("write gap %.3fs during a planned transfer", f.LongestWriteGap)
	}
	if now := lc.Leader(time.Second); now == old {
		t.Fatal("leadership did not move")
	}
	ops, _ := history.ReadFiles(histPath)
	d := lc.Converge(5 * time.Second)
	var cr check.Report
	check.State(&cr, d)
	check.History(&cr, d, ops)
	check.Finish(&cr)
	if !cr.Pass {
		t.Fatalf("history check after transfer: %+v", cr)
	}
	t.Logf("transfer write gap %.3fs", f.LongestWriteGap)
}

// The demo workload is exactly the API's demo data, so seeding it into Raft
// gives the smoke test the slots it expects, and runs pick real slot IDs.
func TestDemoDatasetMatchesAPIDemoSlots(t *testing.T) {
	d, err := DefaultDataset(Demo, "ignored")
	if err != nil {
		t.Fatal(err)
	}
	want := slotstore.DemoSlots(3, slotstore.DefaultTypes, 8)
	if !reflect.DeepEqual(d.Slots(), want) || d.Size() != len(want) {
		t.Fatalf("demo dataset differs from slotstore.DemoSlots: %d vs %d slots", d.Size(), len(want))
	}
	ids := map[string]bool{}
	for _, s := range want {
		ids[s.ClinicID+"/"+s.SlotID] = true
	}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		c, s := d.pick(rng)
		if !ids[c+"/"+s] {
			t.Fatalf("pick returned %s/%s, which is not a demo slot", c, s)
		}
	}
}

// Cost arithmetic: a fixed-cost store and a per-request store over one stage.
func TestPrice(t *testing.T) {
	r := Report{Stages: []StageReport{{Stage: 1, Label: "x", Seconds: 3600, Bookings: 1000,
		Ops: map[string]OpStats{
			OpHold:   {Outcomes: map[string]int{OutOK: 1500, OutSlotTaken: 500, OutOverload: 99}},
			OpBrowse: {Outcomes: map[string]int{OutOK: 3000}},
		}}}}
	ec2 := Price(r, CostModel{PerHour: 0.30, WindowHours: 4})[0]
	if ec2.Writes != 2000 || ec2.Lists != 3000 || !near(ec2.Cost, 0.30) || !near(ec2.PerMBookings, 300) || !near(ec2.WindowIdle, 1.2) {
		t.Fatalf("fixed cost: %+v", ec2)
	}
	dyn := Price(r, CostModel{PerMWrites: 0.625, PerMReads: 0.125, ReadsPerList: 2})[0]
	if want := 2000*0.625/1e6 + 3000*2*0.125/1e6; !near(dyn.Cost, want) {
		t.Fatalf("per-request cost %v, want %v", dyn.Cost, want)
	}
}

func near(a, b float64) bool { return a-b < 1e-9 && b-a < 1e-9 }

func TestParseGrayFaults(t *testing.T) {
	for _, s := range []string{"slow-disk-leader@1s", "slow-disk-leader:20ms@1s", "slow-link-follower:100ms/20ms@2s",
		"slow-link-follower:50ms@2s", "lossy-link-follower:0.3@1s", "lossy-leader@1s", "oneway-follower@1s",
		"partial-leader@1s", "cpu-leader:2@1s", "clock-leader:-5s@1s", "isolate-follower@1s", "heal@3s"} {
		if _, err := ParseFault(s); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"slow-disk-leader:fast@1s", "lossy-leader:1.5@1s", "oneway-follower:x@1s", "cpu-leader:many@1s", "nope@1s"} {
		if _, err := ParseFault(s); err == nil {
			t.Errorf("%s: accepted", s)
		}
	}
	fp, _ := faultParams(SlowLinkFollower, "")
	if fp.dur != 100*time.Millisecond || fp.jitter != 20*time.Millisecond {
		t.Fatalf("defaults: %+v", fp)
	}
}
