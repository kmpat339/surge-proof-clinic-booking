package loadgen

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Config describes one load run.
type Config struct {
	Data Dataset
	Mix  Mix

	// Closed-loop step load: Workers[i] concurrent clients in stage i, each
	// sending its next request as soon as the last one answers.
	Workers []int
	// Open-loop load: Rates[i] requests per second in stage i, sent on a fixed
	// schedule no matter how slow answers are. Latency is measured from the
	// scheduled start, so a slow server cannot hide its tail by slowing the
	// sender down ("coordinated omission"). Use Workers OR Rates.
	Rates       []int
	MaxInflight int // open loop: requests in flight before new ones count as "overload"

	Stage   time.Duration // length of each stage
	Warmup  time.Duration // excluded from each stage's numbers
	Timeout time.Duration // per request; a timeout is an unknown outcome

	// Stop rule (closed loop): stop after a stage whose P95 exceeds SLOP95 or
	// whose error rate exceeds SLOErrors, or after throughput stops growing
	// (less than PlateauGain over the previous stage, twice in a row).
	SLOP95      time.Duration
	SLOErrors   float64
	PlateauGain float64
	NoStop      bool

	Seed int64
	// History, if set, records every operation (for raftcheck/Porcupine).
	History *history.Writer
	// Progress, if set, is called after each stage.
	Progress func(StageReport)

	// Faults to inject during the run (times are from the run's start), and
	// the injector that performs them and watches the leader.
	Faults   []Fault
	Injector Injector
	// OnFault, if set, is called after each fault is injected.
	OnFault func(FaultEvent)
}

func (c *Config) defaults() {
	if c.Stage == 0 {
		c.Stage = 30 * time.Second
	}
	if c.Timeout == 0 {
		c.Timeout = 5 * time.Second
	}
	if c.SLOP95 == 0 {
		c.SLOP95 = 500 * time.Millisecond
	}
	if c.SLOErrors == 0 {
		c.SLOErrors = 0.01
	}
	if c.PlateauGain == 0 {
		c.PlateauGain = 0.05
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 10000
	}
	if c.Seed == 0 {
		c.Seed = 1
	}
}

// Outcome labels.
const (
	OutOK             = history.OK
	OutSlotTaken      = history.SlotTaken
	OutPatientHasHold = history.PatientHasHold
	OutNotFound       = history.NotFound
	OutHoldExpired    = history.HoldExpired
	OutUnknown        = history.Unknown // timeout / store unavailable: outcome unknown
	OutError          = history.Error   // any other failure (e.g. throttling)
	OutOverload       = "overload"      // open loop: too many requests in flight, not sent
	OutBusy           = history.Busy    // the store shed it (admission control): not applied
)

// Outcome classifies a store error.
func Outcome(err error) string {
	switch {
	case err == nil:
		return OutOK
	case errors.Is(err, slotstore.ErrSlotTaken):
		return OutSlotTaken
	case errors.Is(err, slotstore.ErrPatientHasHold):
		return OutPatientHasHold
	case errors.Is(err, slotstore.ErrNotFound):
		return OutNotFound
	case errors.Is(err, slotstore.ErrHoldExpired):
		return OutHoldExpired
	case errors.Is(err, client.ErrBusy):
		return OutBusy
	case errors.Is(err, context.DeadlineExceeded), IsUnknown(err):
		return OutUnknown
	}
	return OutError
}

// sample is one finished operation.
type sample struct {
	op, outcome string
	start, end  int64 // history.Now() ns; start = scheduled start in open loop
}

// session is one simulated patient flow: holds it got, to confirm or release.
type session struct {
	id       int
	rng      *rand.Rand
	receipts []slotstore.Hold
	n        int
}

// Run drives the store and returns the report.
func Run(ctx context.Context, cfg Config, st slotstore.Store) (Report, error) {
	cfg.defaults()
	if (len(cfg.Workers) == 0) == (len(cfg.Rates) == 0) {
		return Report{}, errors.New("loadgen: set exactly one of Workers or Rates")
	}
	r := &runner{cfg: cfg, st: st, t0: history.Now(), buckets: map[int]*bucket{}}
	done := make(chan struct{})
	var bg sync.WaitGroup
	if cfg.Injector != nil {
		bg.Add(2)
		go func() { defer bg.Done(); r.injectFaults(ctx, done) }()
		go func() { defer bg.Done(); r.watchLeader(ctx, done) }()
	}
	var rep Report
	var err error
	if len(cfg.Workers) > 0 {
		rep, err = r.closedLoop(ctx)
	} else {
		rep, err = r.openLoop(ctx)
	}
	close(done)
	bg.Wait()
	rep.TimeSeries = r.series()
	r.mu.Lock()
	events, leaders := append([]FaultEvent(nil), r.events...), append([]LeaderChange(nil), r.leaders...)
	r.mu.Unlock()
	rep.Leaders = leaders
	rep.Faults = r.analyzeFaults(r.t0, events, rep.TimeSeries)
	return rep, err
}

// injectFaults fires each fault at its time.
func (r *runner) injectFaults(ctx context.Context, done chan struct{}) {
	faults := append([]Fault(nil), r.cfg.Faults...)
	sort.Slice(faults, func(i, j int) bool { return faults[i].At < faults[j].At })
	for _, f := range faults {
		wait := time.Duration(r.t0 + int64(f.At) - history.Now())
		select {
		case <-time.After(wait):
		case <-done:
			return
		case <-ctx.Done():
			return
		}
		at := float64(history.Now()-r.t0) / 1e9
		ev := r.cfg.Injector.Inject(ctx, f.Kind)
		ev.At = at
		r.mu.Lock()
		r.events = append(r.events, ev)
		r.mu.Unlock()
		if r.cfg.OnFault != nil {
			r.cfg.OnFault(ev)
		}
	}
}

// watchLeader records every leader change it sees (polled every 250 ms).
func (r *runner) watchLeader(ctx context.Context, done chan struct{}) {
	last, lastTerm := "?", uint64(0)
	for {
		c, cancel := context.WithTimeout(ctx, time.Second)
		id, term := r.cfg.Injector.Leader(c)
		cancel()
		if id != last || term != lastTerm {
			r.mu.Lock()
			r.leaders = append(r.leaders, LeaderChange{At: float64(history.Now()-r.t0) / 1e9, Leader: id, Term: term})
			r.mu.Unlock()
			last, lastTerm = id, term
		}
		select {
		case <-time.After(250 * time.Millisecond):
		case <-done:
			return
		case <-ctx.Done():
			return
		}
	}
}

type runner struct {
	cfg Config
	st  slotstore.Store
	t0  int64 // history.Now() at the start of the run

	mu       sync.Mutex
	samples  []sample
	buckets  map[int]*bucket // second since t0 -> what finished in it
	writesOK []writeDone     // successful holds/confirms/releases (for failover gaps)
	events   []FaultEvent
	leaders  []LeaderChange
}

type bucket struct {
	requests, ok, failed, writesOK int
	lat                            []time.Duration
}

type writeDone struct{ start, end int64 }

func (r *runner) record(s sample) {
	r.mu.Lock()
	r.samples = append(r.samples, s)
	sec := int((s.end - r.t0) / 1e9)
	b := r.buckets[sec]
	if b == nil {
		b = &bucket{}
		r.buckets[sec] = b
	}
	b.requests++
	switch s.outcome {
	case OutUnknown, OutError, OutOverload:
		b.failed++
	default:
		b.ok++
		b.lat = append(b.lat, time.Duration(s.end-s.start))
	}
	if s.outcome == OutOK && s.op != OpBrowse {
		b.writesOK++
		r.writesOK = append(r.writesOK, writeDone{start: s.start, end: s.end})
	}
	r.mu.Unlock()
}

// Second is one second of the run's timeline.
type Second struct {
	T                                    int // seconds since the run started
	Requests, Answered, Failed, WritesOK int
	P50ms, P95ms, P99ms                  float64
	Leader                               string // leader at the end of this second ("" = none)
}

// series turns the buckets into a gap-free timeline.
func (r *runner) series() []Second {
	r.mu.Lock()
	defer r.mu.Unlock()
	last := -1
	for sec := range r.buckets {
		last = max(last, sec)
	}
	out := make([]Second, 0, last+1)
	li := 0
	leader := ""
	for sec := 0; sec <= last; sec++ {
		for li < len(r.leaders) && r.leaders[li].At < float64(sec+1) {
			leader = r.leaders[li].Leader
			li++
		}
		s := Second{T: sec, Leader: leader}
		if b := r.buckets[sec]; b != nil {
			lat := latencyStats(b.lat)
			s.Requests, s.Answered, s.Failed, s.WritesOK = b.requests, b.ok, b.failed, b.writesOK
			s.P50ms, s.P95ms, s.P99ms = ms(lat.P50), ms(lat.P95), ms(lat.P99)
		}
		out = append(out, s)
	}
	return out
}

func ms(d time.Duration) float64 { return float64(d) / 1e6 }

// drain returns and clears the samples collected so far.
func (r *runner) drain() []sample {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.samples
	r.samples = make([]sample, 0, len(out))
	return out
}

// do performs one op for a session. scheduled is the open-loop start time
// (0 in closed loop: the op starts now).
func (r *runner) do(ctx context.Context, s *session, scheduled int64) {
	op := r.cfg.Mix.pick(s.rng)
	if (op == OpConfirm || op == OpRelease) && len(s.receipts) == 0 {
		op = OpHold // nothing to confirm yet: hold first
	}
	start := history.Now()
	if scheduled != 0 {
		start = scheduled
	}
	cctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	h := history.Op{Client: s.id, Op: op}
	var err error
	switch op {
	case OpBrowse:
		clinic, _ := r.cfg.Data.pick(s.rng)
		var slots []slotstore.Slot
		slots, err = r.st.ListOpen(cctx, clinic, ApptType)
		h.Op, h.Clinic = history.OpList, clinic
		if r.cfg.History != nil && err == nil && len(slots) <= 200 { // big lists aren't worth storing
			for _, sl := range slots {
				h.Open = append(h.Open, sl.SlotID)
			}
		}
	case OpHold:
		clinic, slot := r.cfg.Data.pick(s.rng)
		s.n++
		patient := fmt.Sprintf("%s-p%d-%d", r.cfg.Data.RunID, s.id, s.n)
		var rc slotstore.Hold
		rc, err = r.st.Hold(cctx, clinic, slot, patient, patient)
		h.Clinic, h.Slot, h.Patient, h.Key = clinic, slot, patient, patient
		if err == nil {
			s.receipts = append(s.receipts, rc)
			h.ExpiresAt = rc.ExpiresAt.UnixNano()
		}
	case OpConfirm, OpRelease:
		i := s.rng.Intn(len(s.receipts))
		rc := s.receipts[i]
		s.receipts = append(s.receipts[:i], s.receipts[i+1:]...)
		if op == OpConfirm {
			err = r.st.Confirm(cctx, rc)
		} else {
			err = r.st.Release(cctx, rc)
		}
		h.Clinic, h.Slot, h.Patient, h.ExpiresAt = rc.ClinicID, rc.SlotID, rc.PatientID, rc.ExpiresAt.UnixNano()
	}
	end := history.Now()
	out := Outcome(err)
	r.record(sample{op: op, outcome: out, start: start, end: end})
	if r.cfg.History != nil {
		h.Start, h.End, h.Outcome = start, end, out
		r.cfg.History.Add(h)
	}
}

// ---------------------------------------------------------------- closed loop

func (r *runner) closedLoop(ctx context.Context) (Report, error) {
	rep := Report{Mode: "closed", Config: summarize(r.cfg)}
	var wg sync.WaitGroup
	stopAll := make(chan struct{})
	running := 0
	plateau := 0
	var prevTput float64

	for i, n := range r.cfg.Workers {
		for ; running < n; running++ { // add workers; earlier ones keep running
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				s := &session{id: id, rng: rand.New(rand.NewSource(r.cfg.Seed*1_000_003 + int64(id)))}
				for {
					select {
					case <-stopAll:
						return
					case <-ctx.Done():
						return
					default:
					}
					r.do(ctx, s, 0)
				}
			}(running)
		}
		sr, err := r.stage(ctx, i, fmt.Sprintf("%d workers", n), n, 0)
		if err != nil {
			close(stopAll)
			wg.Wait()
			return rep, err
		}
		rep.Stages = append(rep.Stages, sr)
		if r.cfg.Progress != nil {
			r.cfg.Progress(sr)
		}
		if r.cfg.NoStop {
			continue
		}
		if !sr.WithinSLO {
			rep.StopReason = fmt.Sprintf("stage %d broke the SLO (P95 %v, errors %.2f%%)", i+1, sr.All.P95, 100*sr.ErrorRate)
			break
		}
		if prevTput > 0 && sr.Throughput < prevTput*(1+r.cfg.PlateauGain) {
			if plateau++; plateau >= 2 {
				rep.StopReason = fmt.Sprintf("throughput stopped growing at stage %d", i+1)
				break
			}
		} else {
			plateau = 0
		}
		prevTput = sr.Throughput
	}
	close(stopAll)
	wg.Wait()
	rep.finish()
	return rep, ctx.Err()
}

// stage waits out one stage and summarizes the samples that started in its
// measured window (after warmup).
func (r *runner) stage(ctx context.Context, i int, label string, workers, rate int) (StageReport, error) {
	r.drain()
	t0 := history.Now()
	select {
	case <-time.After(r.cfg.Stage):
	case <-ctx.Done():
		return StageReport{}, ctx.Err()
	}
	t1 := history.Now()
	from := t0 + int64(r.cfg.Warmup)
	var in []sample
	for _, s := range r.drain() {
		if s.start >= from && s.start < t1 {
			in = append(in, s)
		}
	}
	sr := summarizeStage(i+1, label, workers, rate, in, time.Duration(t1-from))
	sr.WithinSLO = sr.All.P95 <= r.cfg.SLOP95 && sr.ErrorRate <= r.cfg.SLOErrors
	return sr, nil
}

// ---------------------------------------------------------------- open loop

func (r *runner) openLoop(ctx context.Context) (Report, error) {
	rep := Report{Mode: "open", Config: summarize(r.cfg)}
	inflight := make(chan struct{}, r.cfg.MaxInflight)
	var wg sync.WaitGroup
	var nextID atomic.Int64
	sessions := sync.Pool{New: func() any {
		id := int(nextID.Add(1))
		return &session{id: id, rng: rand.New(rand.NewSource(r.cfg.Seed*1_000_003 + int64(id)))}
	}}
	for i, rate := range r.cfg.Rates {
		stop := make(chan struct{})
		gen := make(chan struct{})
		go func() { // the schedule: one request every 1/rate seconds, never waiting for answers
			defer close(gen)
			interval := time.Second / time.Duration(rate)
			next := time.Now()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				case <-time.After(time.Until(next)):
				}
				// Catch up if the generator fell behind (send the missed ones now).
				for !time.Now().Before(next) {
					scheduled := history.Now() - int64(time.Since(next))
					select {
					case inflight <- struct{}{}:
						wg.Add(1)
						go func(sched int64) {
							defer wg.Done()
							defer func() { <-inflight }()
							s := sessions.Get().(*session)
							r.do(ctx, s, sched)
							sessions.Put(s)
						}(scheduled)
					default:
						r.record(sample{op: OpHold, outcome: OutOverload, start: scheduled, end: scheduled})
					}
					next = next.Add(interval)
				}
			}
		}()
		sr, err := r.stage(ctx, i, fmt.Sprintf("%d req/s", rate), 0, rate)
		close(stop)
		<-gen
		if err != nil {
			wg.Wait()
			return rep, err
		}
		rep.Stages = append(rep.Stages, sr)
		if r.cfg.Progress != nil {
			r.cfg.Progress(sr)
		}
	}
	wg.Wait()
	rep.finish()
	return rep, ctx.Err()
}

// ---------------------------------------------------------------- stats

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

func latencyStats(lat []time.Duration) Latency {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	l := Latency{Count: len(lat), P50: percentile(lat, 0.50), P95: percentile(lat, 0.95), P99: percentile(lat, 0.99)}
	if len(lat) > 0 {
		l.Max = lat[len(lat)-1]
	}
	return l
}

func summarizeStage(n int, label string, workers, rate int, in []sample, measured time.Duration) StageReport {
	sr := StageReport{Stage: n, Label: label, Workers: workers, Rate: rate, Seconds: measured.Seconds(),
		Ops: map[string]OpStats{}}
	byOp := map[string][]time.Duration{}
	var all []time.Duration
	outcomes := map[string]map[string]int{}
	failures := 0
	for _, s := range in {
		d := time.Duration(s.end - s.start)
		if s.outcome != OutOverload {
			byOp[s.op] = append(byOp[s.op], d)
			all = append(all, d)
		}
		if outcomes[s.op] == nil {
			outcomes[s.op] = map[string]int{}
		}
		outcomes[s.op][s.outcome]++
		switch s.outcome {
		case OutUnknown, OutError, OutOverload:
			failures++
		}
		if s.op == OpConfirm && s.outcome == OutOK {
			sr.Bookings++
		}
		if s.op == OpHold && s.outcome == OutOK {
			sr.HoldsGranted++
		}
	}
	for op, lat := range byOp {
		sr.Ops[op] = OpStats{Latency: latencyStats(lat), Outcomes: outcomes[op],
			Throughput: float64(len(lat)) / measured.Seconds()}
	}
	sr.All = latencyStats(all)
	sr.Requests = len(in)
	if measured > 0 {
		sr.Throughput = float64(len(all)) / measured.Seconds()
		sr.BookingsPerSec = float64(sr.Bookings) / measured.Seconds()
		sr.HoldsPerSec = float64(sr.HoldsGranted) / measured.Seconds()
	}
	if len(in) > 0 {
		sr.ErrorRate = float64(failures) / float64(len(in))
	}
	return sr
}
