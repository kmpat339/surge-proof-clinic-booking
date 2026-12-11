// Command loadgen seeds a slot store and drives it with the E1/E6 workloads.
//
//	loadgen seed -target raft -nodes 10.0.1.10:7000,10.0.2.10:7000,10.0.3.10:7000 -workload concentrated -run-id r1
//	loadgen run  -target raft -nodes ... -workload concentrated -run-id r1 -workers 8,16,32,64,128,256 \
//	             -stage 30s -warmup 5s -csv r1.csv -json r1.json -history r1.jsonl
//
//	loadgen seed -target dynamodb -table clinic-slots -workload concentrated -run-id r2
//	loadgen run  -target dynamodb -table clinic-slots -workload concentrated -run-id r2 ...
//
//	loadgen run  -target api -api http://<alb-address> -workload spread -run-id r1 ...   (store seeded first)
//	loadgen run  -target memory -workload spread -stage 5s                                (smoke test, seeds itself)
//
// Failures (R1-R3) during a run, against nodes started with raftnode -admin:
//
//	loadgen run -target raft -nodes ... -workload concentrated -seed-first -workers 64 -stage 90s -warmup 0s \
//	            -fault kill-leader@30s -timeseries r1-timeline.csv
//	            (kill-follower@30s for R2; isolate-leader@30s -fault heal@50s for R3)
//
// The dataset (clinic and slot IDs) follows from -workload, -run-id, -clinics
// and -slots, so "seed" and "run" agree without talking to each other. Use a
// new -run-id for every run so runs never share slots.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "failover" {
		return failoverCmd(args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "catchup" {
		return catchupCmd(args[1:], stdout, stderr)
	}
	if len(args) == 0 || (args[0] != "seed" && args[0] != "run") {
		fmt.Fprintln(stderr, "usage: loadgen seed|run|failover|catchup [flags]   (loadgen run -h for flags)")
		return 2
	}
	cmd := args[0]
	fs := flag.NewFlagSet("loadgen "+cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		target    = fs.String("target", "raft", "raft | dynamodb | postgres | api | memory")
		nodes     = fs.String("nodes", os.Getenv("RAFT_NODES"), "raft: node API addresses, comma-separated [RAFT_NODES]")
		apiURL    = fs.String("api", "", "api: booking API base URL")
		table     = fs.String("table", os.Getenv("TABLE_NAME"), "dynamodb: table name [TABLE_NAME]")
		endpoint  = fs.String("dynamo-endpoint", os.Getenv("DYNAMODB_ENDPOINT"), "dynamodb: endpoint (DynamoDB Local); empty = AWS")
		pgURL     = fs.String("pg-url", os.Getenv("DATABASE_URL"), "postgres: connection URL, e.g. postgres://user:pw@host:5432/db?sslmode=require [DATABASE_URL]")
		pgConns   = fs.Int("pg-conns", 64, "postgres: connection pool size")
		precheck  = fs.Bool("dynamo-precheck", false, "dynamodb: read each slot before the conditional hold write and skip the write if it is clearly taken (a fairer baseline for rejection-heavy loads)")
		workload  = fs.String("workload", loadgen.Spread, "spread | concentrated | hotslot | demo (the API's demo slots)")
		runID     = fs.String("run-id", "lg"+time.Now().Format("0102-150405"), "prefix for this run's clinic IDs")
		clinics   = fs.Int("clinics", 0, "override the workload's number of clinics")
		slots     = fs.Int("slots", 0, "override the workload's slots per clinic")
		protocol  = fs.String("protocol", "binary", "raft: wire protocol to the nodes: binary (where offered) or http")
		oneHold   = fs.Bool("one-hold-per-patient", false, "raft: enforce one active hold per patient (the DynamoDB store does not)")
		mixFlag   = fs.String("mix", "", "op mix, e.g. browse=70,hold=15,confirm=10,release=5 (default: the workload's)")
		workers   = fs.String("workers", "8,16,32,64,128,256,512", "closed-loop step load: workers per stage")
		rates     = fs.String("rates", "", "open-loop load: requests/s per stage (instead of -workers)")
		stage     = fs.Duration("stage", 30*time.Second, "length of each stage")
		warmup    = fs.Duration("warmup", 5*time.Second, "excluded from each stage's numbers")
		timeout   = fs.Duration("timeout", 5*time.Second, "per-request timeout (a timeout is an unknown outcome)")
		sloP95    = fs.Duration("slo-p95", 500*time.Millisecond, "stop when a stage's P95 exceeds this")
		sloErr    = fs.Float64("slo-errors", 0.01, "stop when a stage's error rate exceeds this")
		noStop    = fs.Bool("no-stop", false, "run every stage even after the SLO breaks")
		seedFirst = fs.Bool("seed-first", false, "run: seed the dataset before running")
		histPath  = fs.String("history", "", "run: write every operation here (for raftcheck)")
		csvPath   = fs.String("csv", "", "run: write per-stage results as CSV")
		jsonPath  = fs.String("json", "", "run: write the full report as JSON")
		seed      = fs.Int64("seed", 1, "random seed for the workload")
		tsPath    = fs.String("timeseries", "", "run: write the run second by second as CSV (for failure charts)")
		surge     = fs.String("surge", "", "open-loop surge: \"base,peak\" req/s, one -stage at each with no warmup, e.g. 500,30000 (use with -timeseries)")
		costHour  = fs.Float64("cost-hourly", 0, "cost: USD per hour of the machines serving the store (e.g. 3 Raft nodes)")
		costW     = fs.Float64("cost-mwrites", 0, "cost: USD per million writes (DynamoDB on-demand: 0.625)")
		costR     = fs.Float64("cost-mreads", 0, "cost: USD per million read units (DynamoDB on-demand: 0.125)")
		costRL    = fs.Float64("cost-reads-per-list", 1, "cost: read units one list costs")
		window    = fs.Float64("window-hours", 0, "cost: also price a vaccine-release window of this many hours")
		faults    faultList
	)
	fs.Var(&faults, "fault", "inject a fault during the run (repeatable; needs -nodes and raftnode -admin): kill-leader@30s, kill-follower@30s, "+
		"isolate-leader@30s, transfer-leader@30s, heal@45s (clears every fault), and gray failures with an optional :param - "+
		"slow-disk-leader:50ms, slow-disk-follower:50ms, slow-link-follower:100ms/20ms, lossy-link-follower:0.2, lossy-leader:0.05, "+
		"oneway-follower, partial-leader, cpu-leader:4, clock-leader:5s, isolate-follower")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "loadgen: "+format+"\n", a...)
		return 2
	}

	ds, err := loadgen.DefaultDataset(*workload, *runID)
	if err != nil {
		return fail("%v", err)
	}
	if *clinics > 0 {
		ds.Clinics = *clinics
	}
	if *slots > 0 {
		ds.SlotsPerClinic = *slots
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var tgt loadgen.Target
	switch *target {
	case "raft":
		if *nodes == "" {
			return fail("-target raft needs -nodes")
		}
		proto := client.ProtocolAuto
		if *protocol == "http" {
			proto = client.ProtocolHTTP
		}
		rt, err := loadgen.NewRaftTargetProtocol(client.ParseNodes(*nodes), proto)
		if err != nil {
			return fail("%v", err)
		}
		rt.OneHoldPerPatient = *oneHold
		tgt = rt
	case "dynamodb":
		if *table == "" {
			return fail("-target dynamodb needs -table")
		}
		tgt, err = newDynamoTarget(ctx, *table, *endpoint, *precheck)
		if err != nil {
			return fail("%v", err)
		}
	case "postgres":
		if *pgURL == "" {
			return fail("-target postgres needs -pg-url (or DATABASE_URL)")
		}
		tgt, err = newPostgresTarget(*pgURL, *pgConns)
		if err != nil {
			return fail("%v", err)
		}
	case "api":
		if *apiURL == "" {
			return fail("-target api needs -api")
		}
		tgt = loadgen.NewAPITarget(*apiURL)
	case "memory":
		tgt = loadgen.NewMemTarget()
		*seedFirst = true // it lives in this process
	default:
		return fail("unknown -target %q", *target)
	}

	if cmd == "seed" || *seedFirst {
		start := time.Now()
		sctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
		err := tgt.Seed(sctx, ds)
		cancel()
		if err != nil {
			return fail("seed: %v", err)
		}
		fmt.Fprintf(stdout, "seeded %d slots (%d clinics x %d) into %s as run %q in %v\n",
			ds.Size(), ds.Clinics, ds.SlotsPerClinic, tgt.Name(), ds.RunID, time.Since(start).Round(time.Millisecond))
		if cmd == "seed" {
			return 0
		}
	}

	mix := loadgen.DefaultMix(*workload)
	if *mixFlag != "" {
		if mix, err = loadgen.ParseMix(*mixFlag); err != nil {
			return fail("%v", err)
		}
	}
	cfg := loadgen.Config{Data: ds, Mix: mix, Stage: *stage, Warmup: *warmup, Timeout: *timeout,
		SLOP95: *sloP95, SLOErrors: *sloErr, NoStop: *noStop, Seed: *seed}
	if *surge != "" {
		// A surge: a quiet stage at the base rate, then the peak at once. The
		// time series shows how fast the store absorbs the jump.
		if cfg.Rates, err = ints(*surge); err != nil || len(cfg.Rates) != 2 {
			return fail("-surge: want \"base,peak\" req/s")
		}
		cfg.Warmup, cfg.NoStop = 0, true
	} else if *rates != "" {
		if cfg.Rates, err = ints(*rates); err != nil {
			return fail("-rates: %v", err)
		}
	} else if cfg.Workers, err = ints(*workers); err != nil {
		return fail("-workers: %v", err)
	}
	if len(faults) > 0 {
		if *nodes == "" {
			return fail("-fault needs -nodes (the Raft nodes' API addresses)")
		}
		inj, err := loadgen.NewRaftInjector(client.ParseNodes(*nodes))
		if err != nil {
			return fail("%v", err)
		}
		cfg.Faults, cfg.Injector = faults, inj
		cfg.OnFault = func(ev loadgen.FaultEvent) {
			if ev.Err != "" {
				fmt.Fprintf(stdout, ">>> %.1fs %s FAILED: %s\n", ev.At, ev.Kind, ev.Err)
			} else {
				fmt.Fprintf(stdout, ">>> %.1fs %s %s (term %d)\n", ev.At, ev.Kind, ev.Node, ev.Term)
			}
		}
	}
	if *histPath != "" {
		hw, err := history.Create(*histPath)
		if err != nil {
			return fail("%v", err)
		}
		defer hw.Close()
		cfg.History = hw
	}

	fmt.Fprintf(stdout, "target=%s workload=%s mix=%s data=%dx%d run=%s stage=%v warmup=%v\n",
		tgt.Name(), ds.Workload, mix, ds.Clinics, ds.SlotsPerClinic, ds.RunID, *stage, *warmup)
	fmt.Fprintf(stdout, "%-5s %-12s %10s %9s %9s %9s %9s %10s %8s %s\n",
		"stage", "load", "req/s", "p50", "p95", "p99", "holds/s", "bookings/s", "errors", "SLO")
	cfg.Progress = func(s loadgen.StageReport) { loadgen.PrintStage(stdout, s) }

	rep, err := loadgen.Run(ctx, cfg, tgt)
	rep.Target = tgt.Name()
	if err != nil && !errors.Is(err, context.Canceled) {
		return fail("run: %v", err)
	}
	if m := rep.MaxSustainable; m != nil {
		fmt.Fprintf(stdout, "max sustainable: %.0f req/s at %s (P95 %v, %.0f holds/s, %.0f bookings/s)\n",
			m.Throughput, m.Label, m.All.P95.Round(time.Microsecond), m.HoldsPerSec, m.BookingsPerSec)
	} else {
		fmt.Fprintln(stdout, "max sustainable: none (no stage met the SLO)")
	}
	if rep.StopReason != "" {
		fmt.Fprintf(stdout, "stopped: %s\n", rep.StopReason)
	}
	rep.PrintFaults(stdout)
	if *costHour > 0 || *costW > 0 || *costR > 0 {
		m := loadgen.CostModel{PerHour: *costHour, PerMWrites: *costW, PerMReads: *costR, ReadsPerList: *costRL, WindowHours: *window}
		rep.Costs = loadgen.Price(rep, m)
		loadgen.PrintCosts(stdout, m, rep.Costs)
	}
	for _, w := range rep.Warnings() {
		fmt.Fprintf(stdout, "WARNING: %s\n", w)
	}
	if rt, ok := tgt.(*loadgen.RaftTarget); ok {
		st := rt.Stats()
		fmt.Fprintf(stdout, "raft client: %d calls, %d attempts (%d binary), %d redirects, %d retries\n", st.Calls, st.Attempts, st.BinAttempts, st.Redirects, st.Retries)
	}
	if x, ok := tgt.(interface{ Extra() map[string]float64 }); ok {
		rep.Extra = x.Extra()
	}
	if *csvPath != "" {
		if err := writeFile(*csvPath, rep.WriteCSV); err != nil {
			return fail("csv: %v", err)
		}
	}
	if *tsPath != "" {
		if err := writeFile(*tsPath, rep.WriteTimeSeriesCSV); err != nil {
			return fail("timeseries: %v", err)
		}
	}
	if *jsonPath != "" {
		if err := writeFile(*jsonPath, func(w io.Writer) error {
			enc := json.NewEncoder(w)
			enc.SetIndent("", "  ")
			return enc.Encode(rep)
		}); err != nil {
			return fail("json: %v", err)
		}
	}
	return 0
}

// faultList collects repeated -fault flags.
type faultList []loadgen.Fault

func (f *faultList) String() string { return fmt.Sprint(*f) }

func (f *faultList) Set(v string) error {
	ft, err := loadgen.ParseFault(v)
	if err != nil {
		return err
	}
	*f = append(*f, ft)
	return nil
}

func ints(s string) ([]int, error) {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("bad number %q", p)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("empty list")
	}
	return out, nil
}

func writeFile(path string, write func(io.Writer) error) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
