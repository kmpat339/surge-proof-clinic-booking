package loadgen

import (
	"encoding/csv"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"
)

// Latency summarizes one set of request latencies.
type Latency struct {
	Count         int
	P50, P95, P99 time.Duration
	Max           time.Duration
}

// OpStats are one op kind's numbers in a stage.
type OpStats struct {
	Throughput float64 // answered requests per second
	Latency    Latency
	Outcomes   map[string]int
}

// StageReport is one stage of a step-load run.
type StageReport struct {
	Stage          int
	Label          string
	Workers, Rate  int
	Seconds        float64 // measured (after warmup)
	Requests       int
	Throughput     float64 // answered requests per second, all ops
	HoldsGranted   int
	HoldsPerSec    float64
	Bookings       int // confirms that succeeded
	BookingsPerSec float64
	ErrorRate      float64 // unknown + error + overload, as a share of requests
	All            Latency
	Ops            map[string]OpStats
	WithinSLO      bool
}

// ConfigSummary records what was run (for the report).
type ConfigSummary struct {
	RunID, Workload, Mix string
	Clinics, SlotsPerCl  int
	StageSeconds, Warmup float64
	Timeout, SLOP95      string
	SLOErrors            float64
	Workers              []int `json:",omitempty"`
	Rates                []int `json:",omitempty"`
}

func summarize(c Config) ConfigSummary {
	return ConfigSummary{RunID: c.Data.RunID, Workload: c.Data.Workload, Mix: c.Mix.String(),
		Clinics: c.Data.Clinics, SlotsPerCl: c.Data.SlotsPerClinic, StageSeconds: c.Stage.Seconds(),
		Warmup: c.Warmup.Seconds(), Timeout: c.Timeout.String(), SLOP95: c.SLOP95.String(),
		SLOErrors: c.SLOErrors, Workers: c.Workers, Rates: c.Rates}
}

// Report is the result of a run.
type Report struct {
	Mode       string // "closed" (step load) or "open" (fixed rates)
	Target     string
	Config     ConfigSummary
	Stages     []StageReport
	StopReason string `json:",omitempty"`
	// MaxSustainable is the best stage that stayed within the SLO
	// (P95 and error rate): the "max sustainable throughput" of E1/E6.
	MaxSustainable *StageReport `json:",omitempty"`

	// Faults injected and how the system recovered from each.
	Faults []FaultReport `json:",omitempty"`
	// Leaders is every leader change seen during the run.
	Leaders []LeaderChange `json:",omitempty"`
	// TimeSeries is the run second by second (for failure charts).
	TimeSeries []Second `json:",omitempty"`
	// Costs prices each stage (when a cost model was given).
	Costs []StageCost `json:",omitempty"`
	// Extra holds target-specific counters for the whole run (e.g. the
	// DynamoDB precheck's reads and skipped writes).
	Extra map[string]float64 `json:",omitempty"`
}

// PrintFaults writes one line per fault with its recovery numbers.
func (r Report) PrintFaults(w io.Writer) {
	if len(r.Faults) == 0 {
		return
	}
	fmt.Fprintf(w, "%-15s %7s %-5s %9s %9s %14s %14s %15s %8s\n", "fault", "at", "node", "pre req/s", "pre w/s",
		"longest gap", "writes resumed", "back to 95%", "failed")
	sec := func(v float64) string {
		if v < 0 {
			return "never"
		}
		return fmt.Sprintf("%.2fs", v)
	}
	for _, f := range r.Faults {
		node := f.Event.Node
		if f.Event.Err != "" {
			node = "ERR"
		}
		fmt.Fprintf(w, "%-15s %6.1fs %-5s %9.0f %9.0f %14s %14s %15s %8d\n", f.Event.Kind, f.Event.At, node,
			f.PreAnsweredPerSec, f.PreWritesPerSec, sec(f.LongestWriteGap), sec(f.WritesResumed), sec(f.RecoveredTo95), f.FailedDuringRecovery)
		if f.Event.Err != "" {
			fmt.Fprintf(w, "    error: %s\n", f.Event.Err)
		}
	}
	for _, l := range r.Leaders {
		who := l.Leader
		if who == "" {
			who = "(none)"
		}
		fmt.Fprintf(w, "  %6.2fs leader %s (term %d)\n", l.At, who, l.Term)
	}
}

// WriteTimeSeriesCSV writes the run second by second.
func (r Report) WriteTimeSeriesCSV(w io.Writer) error {
	cw := csv.NewWriter(w)
	cw.Write([]string{"t_s", "requests", "answered", "failed", "writes_ok", "p50_ms", "p95_ms", "p99_ms", "leader", "event"})
	events := map[int]string{}
	for _, f := range r.Faults {
		events[int(f.Event.At)] += f.Event.Kind + " " + f.Event.Node + ";"
	}
	f := func(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) }
	for _, s := range r.TimeSeries {
		cw.Write([]string{strconv.Itoa(s.T), strconv.Itoa(s.Requests), strconv.Itoa(s.Answered), strconv.Itoa(s.Failed),
			strconv.Itoa(s.WritesOK), f(s.P50ms), f(s.P95ms), f(s.P99ms), s.Leader, events[s.T]})
	}
	cw.Flush()
	return cw.Error()
}

func (r *Report) finish() {
	for i := range r.Stages {
		s := &r.Stages[i]
		if s.WithinSLO && (r.MaxSustainable == nil || s.Throughput > r.MaxSustainable.Throughput) {
			r.MaxSustainable = s
		}
	}
}

// HoldSuccess is the share of holds in a stage that were granted.
func (s StageReport) HoldSuccess() float64 {
	h, ok := s.Ops[OpHold]
	if !ok || h.Latency.Count == 0 {
		return 0
	}
	return float64(h.Outcomes[OutOK]) / float64(h.Latency.Count)
}

// Warnings point out results that measure something other than intended.
func (r Report) Warnings() []string {
	var w []string
	if r.Config.Workload == HotSlot {
		return nil // rejections are the point of the hot-slot rush
	}
	for _, s := range r.Stages {
		if _, ok := s.Ops[OpHold]; ok && s.HoldSuccess() < 0.5 {
			w = append(w, fmt.Sprintf("stage %d: only %.0f%% of holds were granted; the dataset is running out of "+
				"open slots, so throughput is dominated by cheap rejections. Use more -slots (or a new -run-id).",
				s.Stage, 100*s.HoldSuccess()))
			break
		}
	}
	return w
}

// Print writes a human-readable table.
func (r Report) Print(w io.Writer) {
	fmt.Fprintf(w, "target=%s workload=%s mix=%s data=%dx%d mode=%s\n",
		r.Target, r.Config.Workload, r.Config.Mix, r.Config.Clinics, r.Config.SlotsPerCl, r.Mode)
	fmt.Fprintf(w, "%-5s %-12s %10s %9s %9s %9s %9s %10s %8s %s\n",
		"stage", "load", "req/s", "p50", "p95", "p99", "holds/s", "bookings/s", "errors", "SLO")
	for _, s := range r.Stages {
		PrintStage(w, s)
	}
	if r.MaxSustainable != nil {
		m := r.MaxSustainable
		fmt.Fprintf(w, "max sustainable: %.0f req/s at %s (P95 %v, %.0f bookings/s)\n",
			m.Throughput, m.Label, round(m.All.P95), m.BookingsPerSec)
	} else {
		fmt.Fprintln(w, "max sustainable: none (no stage met the SLO)")
	}
	if r.StopReason != "" {
		fmt.Fprintf(w, "stopped: %s\n", r.StopReason)
	}
}

// PrintStage writes one stage's row.
func PrintStage(w io.Writer, s StageReport) {
	slo := "ok"
	if !s.WithinSLO {
		slo = "BROKEN"
	}
	fmt.Fprintf(w, "%-5d %-12s %10.0f %9v %9v %9v %9.0f %10.0f %7.2f%% %s\n",
		s.Stage, s.Label, s.Throughput, round(s.All.P50), round(s.All.P95), round(s.All.P99),
		s.HoldsPerSec, s.BookingsPerSec, 100*s.ErrorRate, slo)
}

func round(d time.Duration) time.Duration {
	switch {
	case d >= 100*time.Millisecond:
		return d.Round(time.Millisecond)
	case d >= time.Millisecond:
		return d.Round(10 * time.Microsecond)
	}
	return d.Round(time.Microsecond)
}

// WriteCSV writes one row per (stage, op), plus an "all" row per stage, for
// charts. Latencies are in milliseconds.
func (r Report) WriteCSV(w io.Writer) error {
	cw := csv.NewWriter(w)
	cw.Write([]string{"target", "workload", "mode", "stage", "workers", "rate", "op", "requests_per_s",
		"p50_ms", "p95_ms", "p99_ms", "max_ms", "holds_per_s", "bookings_per_s", "error_rate", "within_slo", "outcomes"})
	ms := func(d time.Duration) string { return strconv.FormatFloat(float64(d)/1e6, 'f', 3, 64) }
	f := func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) }
	for _, s := range r.Stages {
		row := func(op string, tput float64, l Latency, outcomes map[string]int) {
			var oc string
			keys := make([]string, 0, len(outcomes))
			for k := range outcomes {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				oc += fmt.Sprintf("%s=%d;", k, outcomes[k])
			}
			cw.Write([]string{r.Target, r.Config.Workload, r.Mode, strconv.Itoa(s.Stage), strconv.Itoa(s.Workers),
				strconv.Itoa(s.Rate), op, f(tput), ms(l.P50), ms(l.P95), ms(l.P99), ms(l.Max),
				f(s.HoldsPerSec), f(s.BookingsPerSec), strconv.FormatFloat(s.ErrorRate, 'f', 5, 64),
				strconv.FormatBool(s.WithinSLO), oc})
		}
		row("all", s.Throughput, s.All, nil)
		ops := make([]string, 0, len(s.Ops))
		for op := range s.Ops {
			ops = append(ops, op)
		}
		sort.Strings(ops)
		for _, op := range ops {
			o := s.Ops[op]
			row(op, o.Throughput, o.Latency, o.Outcomes)
		}
	}
	cw.Flush()
	return cw.Error()
}
