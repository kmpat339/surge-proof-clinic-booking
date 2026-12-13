package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// failoverCmd crashes the leader again and again and measures each failover
// (experiment: election-timeout CDF, after Figure 14 of the Raft paper).
//
//	loadgen failover -trials 100 -label 500ms -csv failover-500ms.csv
//
// Each trial: wait until all nodes are up and caught up; write a tiny probe
// entry every -probe-every; crash the leader (/admin/crash); time until a new
// leader has committed in its term (server side) and until probe writes
// succeed again (client side). On AWS the crashed node's container restarts
// by itself; locally, -restart "cmd {id}" brings it back.
func failoverCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("loadgen failover", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodes := fs.String("nodes", os.Getenv("RAFT_NODES"), "Raft node API addresses [RAFT_NODES]")
	trials := fs.Int("trials", 100, "leader crashes to measure")
	probe := fs.Duration("probe-every", 5*time.Millisecond, "how often the probe writes")
	label := fs.String("label", "", "label for this setting (e.g. the election timeout)")
	csvPath := fs.String("csv", "", "write one row per trial here")
	restart := fs.String("restart", "", "local runs: shell command that restarts a crashed node, {id} = its ID")
	settle := fs.Duration("settle", 2*time.Second, "pause after the cluster is healthy before the next crash")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	addrs := splitList(*nodes)
	if len(addrs) == 0 {
		fmt.Fprintln(stderr, "failover: -nodes (or RAFT_NODES) is required")
		return 2
	}
	in, err := loadgen.NewRaftInjector(addrs)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	cl, err := client.New(client.Config{Nodes: addrs, AttemptTimeout: 300 * time.Millisecond})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer cl.Close()
	var w *csv.Writer
	if *csvPath != "" {
		f, err := os.Create(*csvPath)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer f.Close()
		w = csv.NewWriter(f)
		defer w.Flush()
		w.Write([]string{"label", "trial", "old_leader", "new_leader", "old_term", "new_term",
			"leader_s", "writes_resumed_s", "client_gap_s", "error"})
	}
	ctx := context.Background()
	var leaderS, resumedS []float64
	for i := 1; i <= *trials; i++ {
		r := oneFailover(ctx, in, cl, addrs, i, *probe, *restart, *settle)
		fmt.Fprintf(stdout, "trial %3d  %s -> %s  leader %.3fs  writes %.3fs  gap %.3fs %s\n",
			i, r.oldLeader, r.newLeader, r.leaderS, r.resumedS, r.gapS, r.err)
		if r.err == "" {
			leaderS = append(leaderS, r.leaderS)
			resumedS = append(resumedS, r.resumedS)
		}
		if w != nil {
			w.Write([]string{*label, strconv.Itoa(i), r.oldLeader, r.newLeader, strconv.FormatUint(r.oldTerm, 10),
				strconv.FormatUint(r.newTerm, 10), ff(r.leaderS), ff(r.resumedS), ff(r.gapS), r.err})
			w.Flush()
		}
	}
	for name, v := range map[string][]float64{"time without leader": leaderS, "writes resumed": resumedS} {
		if len(v) == 0 {
			continue
		}
		sort.Float64s(v)
		q := func(p float64) float64 { return v[min(len(v)-1, int(p*float64(len(v))))] }
		fmt.Fprintf(stdout, "%s (%s, %d trials): min %.3f  p50 %.3f  p90 %.3f  p99 %.3f  max %.3f s\n",
			name, *label, len(v), v[0], q(0.5), q(0.9), q(0.99), v[len(v)-1])
	}
	return 0
}

type failoverResult struct {
	oldLeader, newLeader    string
	oldTerm, newTerm        uint64
	leaderS, resumedS, gapS float64
	err                     string
}

func oneFailover(ctx context.Context, in *loadgen.RaftInjector, cl *client.Client, addrs []string, trial int,
	probeEvery time.Duration, restart string, settle time.Duration) (r failoverResult) {
	r.leaderS, r.resumedS, r.gapS = -1, -1, -1
	if err := waitHealthy(ctx, cl, addrs, 60*time.Second); err != nil {
		r.err = err.Error()
		return
	}
	time.Sleep(settle)
	// Probe writer: one tiny seed entry per tick, each its own slot.
	pctx, stop := context.WithCancel(ctx)
	var mu sync.Mutex
	type probeOK struct{ sent, done time.Time }
	var oks []probeOK
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk := time.NewTicker(probeEvery)
		defer tk.Stop()
		for n := 0; ; n++ {
			select {
			case <-pctx.Done():
				return
			case <-tk.C:
			}
			wg.Add(1)
			go func(n int) {
				defer wg.Done()
				c, cancel := context.WithTimeout(pctx, 3*time.Second)
				defer cancel()
				sent := time.Now()
				slot := wire.Slot{ClinicID: fmt.Sprintf("fo-%d-%d", trial, sent.UnixNano()), SlotID: strconv.Itoa(n), Type: "probe"}
				if cl.Seed(c, wire.SeedRequest{Slots: []wire.Slot{slot}}) == nil {
					mu.Lock()
					oks = append(oks, probeOK{sent, time.Now()})
					mu.Unlock()
				}
			}(n)
		}
	}()
	defer func() { stop(); wg.Wait() }()
	time.Sleep(300 * time.Millisecond)

	old, term := in.Leader(ctx)
	r.oldLeader, r.oldTerm = old, term
	ev := in.Inject(ctx, loadgen.KillLeader)
	if ev.Err != "" {
		r.err = ev.Err
		return
	}
	// /admin/crash answers first and exits 20 ms later.
	crashAt := time.Now().Add(20 * time.Millisecond)
	// Server side: a different node leads in a later term and has committed
	// in it (it can serve writes).
	deadline := crashAt.Add(30 * time.Second)
	for time.Now().Before(deadline) {
		c, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		st, ok := newLeader(c, cl, addrs, old, term)
		cancel()
		if ok {
			r.newLeader, r.newTerm, r.leaderS = st.ID, st.Term, time.Since(crashAt).Seconds()
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if r.leaderS < 0 {
		r.err = "no new leader within 30s"
	}
	// Client side: first probe write that succeeded after the crash.
	for time.Now().Before(deadline) {
		mu.Lock()
		// first: the earliest success of a probe sent after the crash (one
		// in flight at the crash could still land on the old leader).
		var last, first time.Time
		for _, p := range oks {
			if p.done.Before(crashAt) && p.done.After(last) {
				last = p.done
			}
			if !p.sent.Before(crashAt) && (first.IsZero() || p.done.Before(first)) {
				first = p.done
			}
		}
		mu.Unlock()
		if !first.IsZero() {
			r.resumedS = first.Sub(crashAt).Seconds()
			if !last.IsZero() {
				r.gapS = first.Sub(last).Seconds()
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if restart != "" {
		cmd := exec.Command("sh", "-c", strings.ReplaceAll(restart, "{id}", old))
		if out, err := cmd.CombinedOutput(); err != nil {
			r.err = strings.TrimSpace(fmt.Sprintf("restart %s: %v %s", old, err, out))
		}
	}
	return
}

// newLeader finds a node other than old that leads in a term after oldTerm
// and has committed an entry of its own term.
func newLeader(ctx context.Context, cl *client.Client, addrs []string, old string, oldTerm uint64) (wire.Status, bool) {
	for _, a := range addrs {
		st, err := cl.NodeStatus(ctx, a)
		if err == nil && st.Role == "leader" && st.ID != old && st.Term > oldTerm && st.CommittedInTerm {
			return st, true
		}
	}
	return wire.Status{}, false
}

// waitHealthy waits until every node answers, one leads with a valid lease,
// and every follower has applied what the leader had committed.
func waitHealthy(ctx context.Context, cl *client.Client, addrs []string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var sts []wire.Status
		for _, a := range addrs {
			c, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			st, err := cl.NodeStatus(c, a)
			cancel()
			if err == nil {
				sts = append(sts, st)
			}
		}
		if len(sts) == len(addrs) {
			var lead *wire.Status
			for i := range sts {
				if sts[i].Role == "leader" && sts[i].LeaseValid {
					lead = &sts[i]
				}
			}
			ok := lead != nil
			for _, s := range sts {
				ok = ok && s.Applied+16 >= lead.Commit
			}
			if ok {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("cluster not healthy (all nodes up, a leader, followers caught up) within the timeout")
}

// catchupCmd measures how long the most-behind node takes to catch up with
// what the leader had committed when the command started (experiment: follower
// recovery after a long outage; start it right after healing the follower).
//
//	loadgen catchup -json catchup.json
func catchupCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("loadgen catchup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodes := fs.String("nodes", os.Getenv("RAFT_NODES"), "Raft node API addresses [RAFT_NODES]")
	timeout := fs.Duration("timeout", 15*time.Minute, "give up after this long")
	jsonPath := fs.String("json", "", "write the result here")
	label := fs.String("label", "", "label for this run (e.g. the outage length)")
	heal := fs.Bool("heal", false, "first heal every node (/admin/heal), then measure: ends an isolate-follower outage at a known moment")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	addrs := splitList(*nodes)
	if *heal {
		in, err := loadgen.NewRaftInjector(addrs)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if ev := in.Inject(context.Background(), loadgen.Heal); ev.Err != "" {
			fmt.Fprintln(stderr, "heal:", ev.Err)
			return 1
		}
	}
	cl, err := client.New(client.Config{Nodes: addrs})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer cl.Close()
	ctx := context.Background()
	statuses := func() []wire.Status {
		var out []wire.Status
		for _, a := range addrs {
			c, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			if st, err := cl.NodeStatus(c, a); err == nil {
				out = append(out, st)
			}
			cancel()
		}
		return out
	}
	type result struct {
		Label               string
		Node                string
		LagEntries          uint64  // entries behind the leader's commit at the start
		Seconds             float64 // until it had applied them (-1 = timed out)
		SnapshotsInstalled  uint64  // during the catch-up (InstallSnapshot vs log replay)
		LeaderCommitAtStart uint64
		NodeAppliedAtStart  uint64
	}
	start := time.Now()
	var res result
	res.Label, res.Seconds = *label, -1
	for res.Node == "" && time.Since(start) < 30*time.Second {
		sts := statuses()
		var lead *wire.Status
		for i := range sts {
			if sts[i].Role == "leader" {
				lead = &sts[i]
			}
		}
		if lead == nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		behind := sts[0]
		for _, s := range sts {
			if s.Applied < behind.Applied {
				behind = s
			}
		}
		res.Node, res.LeaderCommitAtStart, res.NodeAppliedAtStart = behind.ID, lead.Commit, behind.Applied
		res.LagEntries = lead.Commit - min(lead.Commit, behind.Applied)
		res.SnapshotsInstalled = behind.SnapshotsInstalled
	}
	for time.Since(start) < *timeout && res.Node != "" {
		for _, s := range statuses() {
			if s.ID == res.Node && s.Applied >= res.LeaderCommitAtStart {
				res.Seconds = time.Since(start).Seconds()
				res.SnapshotsInstalled = s.SnapshotsInstalled - res.SnapshotsInstalled
			}
		}
		if res.Seconds >= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	fmt.Fprintf(stdout, "catch-up of %s: %d entries behind, %.3fs, %d snapshot(s) installed\n",
		res.Node, res.LagEntries, res.Seconds, res.SnapshotsInstalled)
	if *jsonPath != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(*jsonPath, b, 0o644); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	if res.Seconds < 0 {
		return 1
	}
	return 0
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func ff(v float64) string { return strconv.FormatFloat(v, 'f', 4, 64) }
