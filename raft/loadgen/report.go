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
