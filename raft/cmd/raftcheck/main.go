// Command raftcheck is the correctness check run after every experiment
// (proposal §5.3). It reads the store's final state and the clients' history
// and reports double bookings, oversold dose pools, lost bookings and phantom
// bookings. For the Raft store it also checks that all replicas agree.
//
//	raftcheck -nodes 10.0.1.10:7000,10.0.2.10:7000,10.0.3.10:7000 -history run1.jsonl -out run1-check.json
//	raftcheck -state dynamodb-export.json -history run1.jsonl      (any store exported to the same JSON)
//
// With a history it also checks linearizability with Porcupine (-linearizable,
// on by default) and can write Porcupine's HTML visualization (-viz).
//
// Exit status: 0 = pass, 1 = violations found, 2 = could not run the check.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/check"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/linearize"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("raftcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodes := fs.String("nodes", os.Getenv("RAFT_NODES"), "Raft nodes' API addresses, comma-separated [RAFT_NODES]")
	statePath := fs.String("state", "", "read the final state from this JSON file instead of the nodes")
	histPaths := fs.String("history", "", "client history file(s), comma-separated")
	wait := fs.Duration("wait", 30*time.Second, "how long to wait for replicas to apply the same log")
	out := fs.String("out", "", "write the JSON report here")
	lin := fs.Bool("linearizable", true, "check the history for linearizability with Porcupine")
	linTimeout := fs.Duration("lin-timeout", 5*time.Minute, "give up on the linearizability check after this long (result: unknown)")
	viz := fs.String("viz", "", "write Porcupine's HTML visualization of the linearizability check here")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	var rep check.Report
	var final booking.Dump
	switch {
	case *statePath != "":
		b, err := os.ReadFile(*statePath)
		if err == nil {
			err = json.Unmarshal(b, &final)
		}
		if err != nil {
			fmt.Fprintf(stderr, "raftcheck: reading state: %v\n", err)
			return 2
		}
	case *nodes != "":
		dumps, unreachable, err := fetchConverged(client.ParseNodes(*nodes), *wait)
		if err != nil {
			fmt.Fprintf(stderr, "raftcheck: %v\n", err)
			return 2
		}
		rep.Unreachable = unreachable
		check.Replicas(&rep, dumps)
		final = dumps[0]
	default:
		fmt.Fprintln(stderr, "raftcheck: need -nodes or -state")
		fs.Usage()
		return 2
	}

	check.State(&rep, final)
	if *histPaths != "" {
		ops, err := history.ReadFiles(strings.Split(*histPaths, ",")...)
		if err != nil {
			fmt.Fprintf(stderr, "raftcheck: reading history: %v\n", err)
			return 2
		}
		check.History(&rep, final, ops)
		if *lin {
			totals := map[string]int{}
			for _, p := range final.Pools {
				totals[p.Clinic+"/"+p.ID] = int(p.Total)
			}
			res := linearize.Check(ops, totals, *linTimeout)
			rep.Linearizable, rep.LinearizableOps = strings.ToLower(string(res.Verdict)), res.Operations
			fmt.Fprintf(stdout, "linearizability: %s (%d ops over %d keys, %v)\n", res.Verdict, res.Operations, res.Keys, res.Took.Round(time.Millisecond))
			if *viz != "" {
				if err := res.Visualize(*viz); err != nil {
					fmt.Fprintf(stderr, "raftcheck: visualization: %v\n", err)
				}
			}
		}
	}
	check.Finish(&rep)
	printReport(stdout, &rep)

	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintf(stderr, "raftcheck: writing report: %v\n", err)
			return 2
		}
	}
	if !rep.Pass {
		return 1
	}
	return 0
}

// fetchConverged reads /export from every node until all reachable nodes have
// applied the same index (twice in a row, so the log has stopped moving).
func fetchConverged(nodes []string, wait time.Duration) ([]booking.Dump, []string, error) {
	cl, err := client.New(client.Config{Nodes: nodes})
	if err != nil {
		return nil, nil, err
	}
	deadline := time.Now().Add(wait)
	var lastIndex uint64
	stable := 0
	for {
		var dumps []booking.Dump
		var unreachable []string
		for _, n := range nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			d, err := cl.NodeExport(ctx, n)
			cancel()
			if err != nil {
				unreachable = append(unreachable, n)
				continue
			}
			dumps = append(dumps, d)
		}
		same := len(dumps) > 0
		for _, d := range dumps {
			if d.AppliedIndex != dumps[0].AppliedIndex {
				same = false
			}
		}
		if same && dumps[0].AppliedIndex == lastIndex {
			stable++
		} else {
			stable = 0
		}
		if same {
			lastIndex = dumps[0].AppliedIndex
		}
		if stable >= 1 {
			return dumps, unreachable, nil
		}
		if time.Now().After(deadline) {
			if len(dumps) == 0 {
				return nil, unreachable, errors.New("no node reachable")
			}
			// Report what we have; Replicas() will flag the disagreement.
			return dumps, unreachable, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func printReport(w io.Writer, r *check.Report) {
	verdict := "PASS"
	if !r.Pass {
		verdict = "FAIL"
	}
	fmt.Fprintf(w, "correctness check: %s (%d violations)\n", verdict, r.Violations())
	if r.Replicas > 0 {
		fmt.Fprintf(w, "  replicas:           %d read, agree=%v, applied index %d", r.Replicas, r.ReplicasAgree, r.AppliedIndex)
		if len(r.Unreachable) > 0 {
			fmt.Fprintf(w, ", unreachable %v", r.Unreachable)
		}
		fmt.Fprintln(w)
	}
	if r.Linearizable != "" {
		fmt.Fprintf(w, "  linearizable:       %s\n", r.Linearizable)
	}
	fmt.Fprintf(w, "  slots:              %d (booked %d, held %d)\n", r.Slots, r.SlotsBooked, r.SlotsHeld)
	fmt.Fprintf(w, "  dose pools:         %d (booked %d, held %d, left %d)\n", r.Pools, r.DosesBooked, r.DosesHeld, r.DosesLeft)
	if r.HistoryOps > 0 {
		fmt.Fprintf(w, "  history:            %d ops, %d confirmed bookings, %d unknown outcomes\n",
			r.HistoryOps, r.ConfirmedBookings, r.UnknownOutcomes)
	}
	for _, sec := range []struct {
		name  string
		items []string
	}{
		{"double bookings", r.DoubleBookings}, {"oversold", r.Oversold}, {"lost bookings", r.LostBookings},
		{"phantom bookings", r.Phantom}, {"state problems", r.StateProblem},
	} {
		fmt.Fprintf(w, "  %-19s %d\n", sec.name+":", len(sec.items))
		for i, it := range sec.items {
			if i == 10 {
				fmt.Fprintf(w, "      ... and %d more (see the JSON report)\n", len(sec.items)-10)
				break
			}
			fmt.Fprintf(w, "      %s\n", it)
		}
	}
}
