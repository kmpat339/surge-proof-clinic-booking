package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// Fault kinds (proposal E6: R1 kill the leader, R2 kill a follower, R3 cut
// the leader off from the other two).
const (
	KillLeader    = "kill-leader"    // R1
	KillFollower  = "kill-follower"  // R2
	IsolateLeader = "isolate-leader" // R3
	Heal          = "heal"           // undo isolate on every node
	// TransferLeader is a planned leader change (a deploy or restart): the
	// leader hands over without an election timeout.
	TransferLeader = "transfer-leader"

	// Gray failures and partial partitions (/admin/fault). An optional
	// parameter follows a colon: slow-disk-leader:50ms@30s.
	SlowDiskLeader    = "slow-disk-leader"    // every leader fsync +param (default 50ms)
	SlowDiskFollower  = "slow-disk-follower"  // one follower's fsyncs +param
	SlowLinkFollower  = "slow-link-follower"  // leader<->one follower: delay[/jitter] both ways (default 100ms/20ms)
	LossyLinkFollower = "lossy-link-follower" // leader<->one follower: drop this share of messages both ways (default 0.2)
	LossyLeader       = "lossy-leader"        // every link of the leader: drop this share (default 0.05)
	OneWayFollower    = "oneway-follower"     // the leader stops hearing one follower; the follower still hears the leader
	PartialLeader     = "partial-leader"      // leader<->one follower cut, both still reach the other follower (Cloudflare 2020)
	CPULeader         = "cpu-leader"          // param goroutines spin on the leader (default 4)
	ClockLeader       = "clock-leader"        // the leader's wall clock jumps by param (default 5s)
	IsolateFollower   = "isolate-follower"    // one follower cut from everyone (it falls behind; heal to watch it catch up)
)

// faultKinds lists every kind ParseFault accepts.
var faultKinds = []string{KillLeader, KillFollower, IsolateLeader, Heal, TransferLeader, SlowDiskLeader, SlowDiskFollower,
	SlowLinkFollower, LossyLinkFollower, LossyLeader, OneWayFollower, PartialLeader, CPULeader, ClockLeader, IsolateFollower}

// Fault is one scheduled fault: Kind at At after the run starts.
type Fault struct {
	At   time.Duration
	Kind string
}

// ParseFault parses "kill-leader@30s" or "slow-disk-leader:50ms@30s".
func ParseFault(s string) (Fault, error) {
	kind, at, ok := strings.Cut(strings.TrimSpace(s), "@")
	if !ok {
		return Fault{}, fmt.Errorf("fault %q: want kind@time, e.g. kill-leader@30s", s)
	}
	d, err := time.ParseDuration(at)
	if err != nil {
		return Fault{}, fmt.Errorf("fault %q: %v", s, err)
	}
	base, param, _ := strings.Cut(kind, ":")
	known := false
	for _, k := range faultKinds {
		known = known || k == base
	}
	if !known {
		return Fault{}, fmt.Errorf("fault %q: unknown kind (want one of %s)", s, strings.Join(faultKinds, ", "))
	}
	if _, err := faultParams(base, param); err != nil {
		return Fault{}, fmt.Errorf("fault %q: %v", s, err)
	}
	return Fault{At: d, Kind: kind}, nil
}

// faultParam is a gray failure's parameter, with its default filled in.
type faultParam struct {
	dur, jitter time.Duration
	share       float64
	n           int
}

func faultParams(base, p string) (faultParam, error) {
	var fp faultParam
	var err error
	dur := func(def time.Duration) (time.Duration, error) {
		if p == "" {
			return def, nil
		}
		return time.ParseDuration(p)
	}
	switch base {
	case SlowDiskLeader, SlowDiskFollower:
		fp.dur, err = dur(50 * time.Millisecond)
	case ClockLeader:
		fp.dur, err = dur(5 * time.Second)
	case SlowLinkFollower:
		fp.dur, fp.jitter = 100*time.Millisecond, 20*time.Millisecond
		if p != "" {
			d, j, hasJ := strings.Cut(p, "/")
			if fp.dur, err = time.ParseDuration(d); err == nil {
				fp.jitter = 0
				if hasJ {
					fp.jitter, err = time.ParseDuration(j)
				}
			}
		}
	case LossyLinkFollower, LossyLeader:
		fp.share = 0.2
		if base == LossyLeader {
			fp.share = 0.05
		}
		if p != "" {
			fp.share, err = strconv.ParseFloat(p, 64)
			if err == nil && (fp.share < 0 || fp.share > 1) {
				err = fmt.Errorf("loss %v: want 0..1", fp.share)
			}
		}
	case CPULeader:
		fp.n = 4
		if p != "" {
			fp.n, err = strconv.Atoi(p)
		}
	default:
		if p != "" {
			err = fmt.Errorf("%s takes no parameter", base)
		}
	}
	return fp, err
}

// FaultEvent is what happened when a fault was injected.
type FaultEvent struct {
	Kind string
	At   float64 // seconds since the run started
	Node string  // the node it hit
	Term uint64  // the leader's term at the time
	Err  string  `json:",omitempty"`
}

// LeaderChange is a change of leader observed during the run.
type LeaderChange struct {
	At     float64 // seconds since the run started
	Leader string  // "" = no leader known
	Term   uint64
}

// Injector injects faults into a Raft cluster and watches its leader.
type Injector interface {
	Inject(ctx context.Context, kind string) FaultEvent
	Leader(ctx context.Context) (string, uint64)
}

// RaftInjector uses the nodes' /status and /admin endpoints (raftnode -admin).
type RaftInjector struct {
	nodes []string // API addresses
	cl    *client.Client
	hc    *http.Client
}

// NewRaftInjector targets the Raft nodes' API addresses.
func NewRaftInjector(nodes []string) (*RaftInjector, error) {
	cl, err := client.New(client.Config{Nodes: nodes})
	if err != nil {
		return nil, err
	}
	return &RaftInjector{nodes: nodes, cl: cl, hc: &http.Client{Timeout: 2 * time.Second}}, nil
}

type nodeStatus struct {
	addr string
	st   wire.Status
}

// statuses asks every node for its status (unreachable nodes are skipped).
func (in *RaftInjector) statuses(ctx context.Context) []nodeStatus {
	var mu sync.Mutex
	var out []nodeStatus
	var wg sync.WaitGroup
	for _, n := range in.nodes {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			c, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			if st, err := in.cl.NodeStatus(c, n); err == nil {
				mu.Lock()
				out = append(out, nodeStatus{addr: n, st: st})
				mu.Unlock()
			}
		}(n)
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].st.ID < out[j].st.ID })
	return out
}

// Leader returns the leader with the highest term among reachable nodes.
func (in *RaftInjector) Leader(ctx context.Context) (string, uint64) {
	var id string
	var term uint64
	for _, s := range in.statuses(ctx) {
		if s.st.Role == "leader" && s.st.Term >= term {
			id, term = s.st.ID, s.st.Term
		}
	}
	return id, term
}

// Inject performs one fault.
func (in *RaftInjector) Inject(ctx context.Context, kind string) FaultEvent {
	ev := FaultEvent{Kind: kind}
	sts := in.statuses(ctx)
	var leader *nodeStatus
	var followers []nodeStatus
	for i := range sts {
		if sts[i].st.Role == "leader" && (leader == nil || sts[i].st.Term > leader.st.Term) {
			leader = &sts[i]
		}
	}
	for _, s := range sts {
		if leader == nil || s.st.ID != leader.st.ID {
			followers = append(followers, s)
		}
	}
	if leader != nil {
		ev.Term = leader.st.Term
	}
	post := func(addr, path string, body any) error {
		var buf bytes.Buffer
		if body != nil {
			json.NewEncoder(&buf).Encode(body)
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+strings.TrimPrefix(addr, "http://")+path, &buf)
		req.Header.Set("Content-Type", "application/json")
		resp, err := in.hc.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("%s: admin endpoints are off (start raftnode with -admin)", addr)
		}
		if resp.StatusCode >= 300 {
			return fmt.Errorf("%s%s: HTTP %d", addr, path, resp.StatusCode)
		}
		return nil
	}
	var err error
	base, param, _ := strings.Cut(kind, ":")
	fp, _ := faultParams(base, param) // checked by ParseFault
	needLeader := func() bool {
		if leader == nil {
			err = fmt.Errorf("no leader for %s", kind)
			return false
		}
		ev.Node = leader.st.ID
		return true
	}
	needFollower := func() bool {
		if len(followers) == 0 {
			err = fmt.Errorf("no reachable follower for %s", kind)
			return false
		}
		return true
	}
	fault := func(addr string, req wire.FaultRequest) {
		if e := post(addr, wire.PathAdminFault, req); e != nil && err == nil {
			err = e
		}
	}
	link := func(a, b nodeStatus, f wire.LinkFault) { // the a<->b link, both ways
		fault(a.addr, wire.FaultRequest{Links: map[string]wire.LinkFault{b.st.ID: f}})
		fault(b.addr, wire.FaultRequest{Links: map[string]wire.LinkFault{a.st.ID: f}})
	}
	switch base {
	case SlowDiskLeader:
		if needLeader() {
			fault(leader.addr, wire.FaultRequest{FsyncDelay: fp.dur.String()})
		}
	case SlowDiskFollower:
		if needFollower() {
			ev.Node = followers[0].st.ID
			fault(followers[0].addr, wire.FaultRequest{FsyncDelay: fp.dur.String()})
		}
	case CPULeader:
		if needLeader() {
			fault(leader.addr, wire.FaultRequest{CPUBurn: fp.n})
		}
	case ClockLeader:
		if needLeader() {
			fault(leader.addr, wire.FaultRequest{ClockOffset: fp.dur.String()})
		}
	case SlowLinkFollower, LossyLinkFollower, PartialLeader:
		if needLeader() && needFollower() {
			ev.Node = leader.st.ID + "<->" + followers[0].st.ID
			f := wire.LinkFault{DropOut: true, DropIn: true}
			switch base {
			case SlowLinkFollower:
				f = wire.LinkFault{Delay: fp.dur.String(), Jitter: fp.jitter.String()}
			case LossyLinkFollower:
				f = wire.LinkFault{Loss: fp.share}
			}
			link(*leader, followers[0], f)
		}
	case LossyLeader:
		if needLeader() {
			links := map[string]wire.LinkFault{}
			for _, f := range followers {
				links[f.st.ID] = wire.LinkFault{Loss: fp.share}
				fault(f.addr, wire.FaultRequest{Links: map[string]wire.LinkFault{leader.st.ID: {Loss: fp.share}}})
			}
			fault(leader.addr, wire.FaultRequest{Links: links})
		}
	case OneWayFollower:
		if needLeader() && needFollower() {
			ev.Node = followers[0].st.ID + "->" + leader.st.ID
			fault(leader.addr, wire.FaultRequest{Links: map[string]wire.LinkFault{followers[0].st.ID: {DropIn: true}}})
		}
	case IsolateFollower:
		if needFollower() {
			ev.Node = followers[0].st.ID
			var peers []string
			for _, s := range sts {
				if s.st.ID != followers[0].st.ID {
					peers = append(peers, s.st.ID)
				}
			}
			err = post(followers[0].addr, wire.PathAdminIsolate, wire.IsolateRequest{Peers: peers})
		}
	case KillLeader, IsolateLeader:
		if leader == nil {
			err = fmt.Errorf("no leader to %s", kind)
			break
		}
		ev.Node = leader.st.ID
		if kind == KillLeader {
			err = post(leader.addr, wire.PathAdminCrash, nil)
		} else {
			var peers []string
			for _, f := range followers {
				peers = append(peers, f.st.ID)
			}
			err = post(leader.addr, wire.PathAdminIsolate, wire.IsolateRequest{Peers: peers})
		}
	case TransferLeader:
		if leader == nil {
			err = fmt.Errorf("no leader to transfer from")
			break
		}
		ev.Node = leader.st.ID
		err = post(leader.addr, wire.PathAdminTransfer, wire.TransferRequest{})
	case KillFollower:
		if len(followers) == 0 {
			err = fmt.Errorf("no reachable follower")
			break
		}
		ev.Node = followers[0].st.ID
		err = post(followers[0].addr, wire.PathAdminCrash, nil)
	case Heal:
		ev.Node = "all"
		for _, s := range sts {
			if e := post(s.addr, wire.PathAdminHeal, nil); e != nil && err == nil {
				err = e
			}
		}
	default:
		err = fmt.Errorf("unknown fault %q", kind)
	}
	if err != nil {
		ev.Err = err.Error()
	}
	return ev
}

// ---------------------------------------------------------------- recovery analysis

// FaultReport measures how the system got through one fault.
type FaultReport struct {
	Event FaultEvent
	// PreWritesPerSec: successful writes/s in the 10 s before the fault.
	PreWritesPerSec float64
	// LongestWriteGap: the longest stretch (in the 60 s after the fault) with
	// no successful write at all: the failover pause.
	LongestWriteGap float64
	// WritesResumed: seconds from the fault to the end of that longest gap,
	// i.e. when the new leader was serving writes again. (Writes can still
	// succeed for a few ms after the fault is requested, before the crash or
	// partition takes effect, so "first write after the fault" would mislead.)
	WritesResumed float64
	// PreAnsweredPerSec: requests/s answered (any definite answer) in the
	// whole seconds before the fault.
	PreAnsweredPerSec float64
	// RecoveredTo95: seconds until answered requests/s were back to 95% of
	// the pre-fault rate, averaged over two seconds (E5's metric). -1 if never.
	RecoveredTo95 float64
	// FailedDuringRecovery: requests that got no definite answer (unknown or
	// error) between the fault and recovery.
	FailedDuringRecovery int
}

func (r *runner) analyzeFaults(t0 int64, events []FaultEvent, series []Second) []FaultReport {
	r.mu.Lock()
	writes := append([]writeDone(nil), r.writesOK...)
	r.mu.Unlock()
	sort.Slice(writes, func(i, j int) bool { return writes[i].end < writes[j].end })
	var out []FaultReport
	for _, ev := range events {
		f := t0 + int64(ev.At*1e9)
		fr := FaultReport{Event: ev, WritesResumed: -1, RecoveredTo95: -1}
		// Pre-fault rate over up to 10 s before.
		from := max(t0, f-int64(10*time.Second))
		n := 0
		for _, w := range writes {
			if w.end >= from && w.end < f {
				n++
			}
		}
		if f > from {
			fr.PreWritesPerSec = float64(n) / (float64(f-from) / 1e9)
		}
		// Longest gap between successful writes in [f, f+60s].
		limit := f + int64(60*time.Second)
		prev := f
		for _, w := range writes {
			if w.end < f {
				continue
			}
			if w.end > limit {
				break
			}
			if g := float64(w.end-prev) / 1e9; g > fr.LongestWriteGap {
				fr.LongestWriteGap = g
				fr.WritesResumed = float64(w.end-f) / 1e9
			}
			prev = w.end
		}
		if fr.LongestWriteGap < 0.1 && fr.WritesResumed >= 0 {
			// No real pause (e.g. a follower died): writes never stopped.
			fr.WritesResumed = 0
		}
		if fr.WritesResumed < 0 {
			// Writes never resumed: the gap runs from the last write (or the
			// fault) to the end of the run, capped at the 60 s window.
			end := min(float64(len(series)), ev.At+60)
			if g := end - float64(prev-t0)/1e9; g > fr.LongestWriteGap {
				fr.LongestWriteGap = g
			}
		}
		// Recovery: answered requests/s back to 95% of the pre-fault rate,
		// averaged over two whole 1-second buckets after the fault (the last,
		// partial bucket is never used). Answered requests, not successful
		// writes: as a clinic fills up, more holds are (correctly) rejected,
		// so the write rate falls during any run and would make a recovered
		// system look unrecovered. The write gap above measures the pause.
		startSec := int(ev.At)
		var preSum, preN int
		for _, s := range series {
			if s.T < startSec && s.T >= startSec-10 {
				preSum += s.Answered
				preN++
			}
		}
		if preN > 0 {
			fr.PreAnsweredPerSec = float64(preSum) / float64(preN)
		}
		target := 0.95 * fr.PreAnsweredPerSec
		for i := range series {
			if series[i].T <= startSec || i+2 >= len(series) {
				continue
			}
			if float64(series[i].Answered+series[i+1].Answered)/2 >= target {
				fr.RecoveredTo95 = float64(series[i].T) - ev.At
				break
			}
		}
		end := len(series)
		if fr.RecoveredTo95 >= 0 {
			end = int(ev.At+fr.RecoveredTo95) + 1
		}
		for _, s := range series {
			if s.T >= startSec && s.T < end {
				fr.FailedDuringRecovery += s.Failed
			}
		}
		out = append(out, fr)
	}
	return out
}
