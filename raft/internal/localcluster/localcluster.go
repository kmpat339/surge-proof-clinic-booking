// Package localcluster runs a 3-node Raft slot store inside one process for
// tests: Raft traffic goes over core.SimNetwork (so tests can cut links), and
// each node serves the real HTTP API on a fixed localhost address (so a node
// can be killed and restarted at the same address, like a real server).
package localcluster

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/escrow"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/replica"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/server"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// Options tune the cluster. Zero values get test-speed defaults.
type Options struct {
	Heartbeat, ElectionTimeout time.Duration
	Replica                    replica.Config
	// SnapshotKeep and SegmentBytes go to core.Config (small values make
	// tests exercise InstallSnapshot and WAL compaction).
	SnapshotKeep int
	SegmentBytes int64
	// Groups > 1 runs Multi-Raft: that many Raft groups per node, over one
	// transport, with group g's preferred leader on node g (leaders spread).
	Groups int
	// EscrowInterval is how often the escrow rebalancer runs (default 20 ms).
	EscrowInterval time.Duration
	// ClockFor, if set, gives each node its own wall clock for hold-time
	// stamps (clock-skew experiments).
	ClockFor func(id string) func() time.Time
	// Wrap, if set, wraps each node's HTTP handler (e.g. to inject faults).
	Wrap func(id string, h http.Handler) http.Handler
	// WrapBin, if set, maps each node's binary address to the one it
	// advertises (e.g. a fault-injecting proxy in front of it).
	WrapBin func(id, addr string) string
}

// Cluster is a running 3-node cluster.
type Cluster struct {
	t    testing.TB
	opts Options
	dir  string
	Net  *core.SimNetwork
	IDs  []string
	Addr map[string]string // node ID -> HTTP API address (host:port)
	Bin  map[string]string // node ID -> binary protocol address

	mu    sync.Mutex
	nodes map[string]*node
	// snapshot counters of nodes that were killed (their status is gone)
	killedTaken, killedSent, killedInstalled uint64
}

// SnapshotCounts adds up, over every node that ever ran, the snapshots taken
// by the state machine, sent by leaders and installed by followers.
func (c *Cluster) SnapshotCounts() (taken, sent, installed uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	taken, sent, installed = c.killedTaken, c.killedSent, c.killedInstalled
	for _, n := range c.nodes {
		for _, r := range n.reps {
			s := r.Node().Status()
			taken += r.Stats().Snapshots
			sent += s.SnapshotsSent
			installed += s.SnapshotsInstalled
		}
	}
	return
}

type node struct {
	rep  *replica.Replica   // group 0
	reps []*replica.Replica // every group
	// escrow rebalancer (Multi-Raft only)
	rb       *escrow.Rebalancer
	rbCancel context.CancelFunc
	srv      *http.Server
	api      *server.Server
	ln       net.Listener
}

// Start launches a 3-node cluster and registers cleanup with t.
func Start(t testing.TB, opts Options) *Cluster {
	t.Helper()
	if opts.Heartbeat == 0 {
		opts.Heartbeat = 20 * time.Millisecond
	}
	if opts.ElectionTimeout == 0 {
		opts.ElectionTimeout = 200 * time.Millisecond
	}
	c := &Cluster{t: t, opts: opts, dir: t.TempDir(), Net: core.NewSimNetwork(1),
		IDs: []string{"n1", "n2", "n3"}, Addr: map[string]string{}, Bin: map[string]string{}, nodes: map[string]*node{}}
	for _, id := range c.IDs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.Addr[id] = ln.Addr().String()
		c.startWith(id, ln)
	}
	for _, id := range c.IDs {
		c.startRebalancer(id)
	}
	t.Cleanup(func() {
		for _, id := range c.IDs {
			c.Kill(id)
		}
	})
	return c
}

// startRebalancer runs the escrow rebalancer on a node (Multi-Raft only); it
// acts while the node leads group 0, like in raftnode.
func (c *Cluster) startRebalancer(id string) {
	if c.opts.Groups <= 1 {
		return
	}
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	if n == nil {
		return
	}
	reps := n.reps
	every := c.opts.EscrowInterval
	if every == 0 {
		every = 20 * time.Millisecond
	}
	n.rb = &escrow.Rebalancer{Client: submitter{c}, Interval: every,
		View:   func() []wire.EscrowGroup { return server.EscrowView(reps) },
		Active: func() bool { return reps[0].Node().Status().Role == core.Leader }}
	ctx, cancel := context.WithCancel(context.Background())
	n.rbCancel = cancel
	go n.rb.Run(ctx)
}

// submitter applies escrow steps on the in-process leader of their group
// (raftnode uses the network client instead).
type submitter struct{ c *Cluster }

func (s submitter) Escrow(ctx context.Context, req wire.EscrowRequest) error {
	cmd, err := server.EscrowCommand(req)
	if err != nil {
		return err
	}
	s.c.mu.Lock()
	var leader *replica.Replica
	for _, n := range s.c.nodes {
		if n.reps[req.Group].Node().Status().Role == core.Leader {
			leader = n.reps[req.Group]
		}
	}
	s.c.mu.Unlock()
	if leader == nil {
		return fmt.Errorf("group %d has no leader", req.Group)
	}
	return leader.Escrow(ctx, cmd)
}

// EscrowMoved adds up the doses every rebalancer moved (running nodes).
func (c *Cluster) EscrowMoved() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var total uint64
	for _, n := range c.nodes {
		if n.rb != nil {
			total += n.rb.Moved()
		}
	}
	return total
}

// Addrs returns every node's API address, in ID order.
func (c *Cluster) Addrs() []string {
	out := make([]string, len(c.IDs))
	for i, id := range c.IDs {
		out[i] = c.Addr[id]
	}
	return out
}

func (c *Cluster) startWith(id string, ln net.Listener) {
	c.t.Helper()
	groups := max(c.opts.Groups, 1)
	trs := []core.Transport{c.Net.Transport(id)}
	if groups > 1 {
		trs = core.Mux(trs[0], groups)
	}
	var reps []*replica.Replica
	var err error
	for g := 0; g < groups; g++ {
		dir := filepath.Join(c.dir, id)
		preferred := ""
		if groups > 1 {
			dir = filepath.Join(dir, fmt.Sprintf("g%d", g))
			preferred = c.IDs[g%len(c.IDs)]
		}
		n, err := core.NewNode(core.Config{ID: id, Peers: c.IDs, DataDir: dir,
			HeartbeatInterval: c.opts.Heartbeat, ElectionTimeout: c.opts.ElectionTimeout,
			SnapshotKeep: c.opts.SnapshotKeep, SegmentBytes: c.opts.SegmentBytes, PreferredLeader: preferred}, trs[g])
		if err != nil {
			c.t.Fatal(err)
		}
		rcfg := c.opts.Replica
		if c.opts.ClockFor != nil {
			rcfg.Clock = c.opts.ClockFor(id)
		}
		reps = append(reps, replica.New(n, booking.NewFSM(), rcfg))
	}
	srv0 := server.NewGroups(reps, c.Addr)
	srv0.Admin = &admin{c: c, id: id}
	// Binary protocol on a fixed port per node (kept across restarts).
	addr := c.Bin[id]
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var bln net.Listener
	for i := 0; i < 50; i++ {
		if bln, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	c.Bin[id] = bln.Addr().String()
	srv0.BinAddr = c.Bin[id]
	if c.opts.WrapBin != nil {
		srv0.BinAddr = c.opts.WrapBin(id, c.Bin[id])
	}
	go srv0.ServeBinary(bln)
	var h http.Handler = srv0.Handler()
	if c.opts.Wrap != nil {
		h = c.opts.Wrap(id, h)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	c.mu.Lock()
	c.nodes[id] = &node{rep: reps[0], reps: reps, srv: srv, api: srv0, ln: ln}
	c.mu.Unlock()
}

// Kill stops a node abruptly: its HTTP connections drop and Raft stops.
func (c *Cluster) Kill(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	if n.rbCancel != nil {
		n.rbCancel()
	}
	n.srv.Close()
	n.api.CloseBinary()
	for _, r := range n.reps {
		r.Node().Stop()
		r.Stop()
		s := r.Node().Status()
		c.mu.Lock()
		c.killedTaken += r.Stats().Snapshots
		c.killedSent += s.SnapshotsSent
		c.killedInstalled += s.SnapshotsInstalled
		c.mu.Unlock()
	}
}

// Restart brings a killed node back at the same address; it replays its WAL.
func (c *Cluster) Restart(id string) {
	c.t.Helper()
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ { // the old socket may take a moment to free up
		if ln, err = net.Listen("tcp", c.Addr[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	c.startWith(id, ln)
	c.startRebalancer(id)
}

// Replica returns a running node's replica (nil if killed).
func (c *Cluster) Replica(id string) *replica.Replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := c.nodes[id]; n != nil {
		return n.rep
	}
	return nil
}

// Leader waits for a node that is leader with a valid lease and returns its ID.
func (c *Cluster) Leader(timeout time.Duration) string {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l := c.leaders(); l != nil {
			return l[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return ""
}

// leaders returns each group's working leader (one that has committed in its
// term; it normally also holds a lease, except after a leadership transfer
// that timed out), or nil if some group has none.
func (c *Cluster) leaders() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, max(c.opts.Groups, 1))
	for g := range out {
		for id, n := range c.nodes {
			if s := n.reps[g].Node().Status(); s.Role == core.Leader && s.CommittedInTerm {
				out[g] = id
			}
		}
		if out[g] == "" {
			return nil
		}
	}
	return out
}

// Leaders returns every group's leader (Multi-Raft), waiting up to timeout.
func (c *Cluster) Leaders(timeout time.Duration) []string {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l := c.leaders(); l != nil {
			return l
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("not every group has a leader")
	return nil
}

// Group returns a running node's replica of group g (nil if killed).
func (c *Cluster) Group(id string, g int) *replica.Replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := c.nodes[id]; n != nil {
		return n.reps[g]
	}
	return nil
}

// Converge waits until every running node has applied the leader's commit
// index, checks their states are identical and the invariants hold, and
// returns the common state.
func (c *Cluster) Converge(timeout time.Duration) booking.Dump {
	c.t.Helper()
	groups := max(c.opts.Groups, 1)
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		ok := true
		commits := make([]uint64, groups)
		for g := range commits {
			for _, n := range c.nodes {
				if s := n.reps[g].Node().Status(); s.Role == core.Leader {
					commits[g] = s.Commit
				}
			}
			if commits[g] == 0 {
				ok = false
			}
		}
		var dumps []booking.Dump
		for _, n := range c.nodes {
			per := make([]booking.Dump, groups)
			for g, r := range n.reps {
				if r.FSM().Applied() != commits[g] {
					ok = false
				}
				per[g] = r.FSM().Export()
			}
			dumps = append(dumps, booking.MergeDumps(per))
		}
		var invErr error
		if ok {
			for _, n := range c.nodes {
				for _, r := range n.reps {
					if err := r.FSM().CheckInvariants(); err != nil && invErr == nil {
						invErr = err
					}
				}
			}
		}
		c.mu.Unlock()
		if ok {
			if invErr != nil {
				c.t.Fatal(invErr)
			}
			for i := 1; i < len(dumps); i++ {
				if !reflect.DeepEqual(dumps[0], dumps[i]) {
					c.t.Fatalf("replicas diverged:\n%+v\n%+v", dumps[0], dumps[i])
				}
			}
			return dumps[0]
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("cluster did not converge (leader commits %v)", commits)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// admin injects faults for loadgen tests: crash = Kill, isolate = cut every
// link of this node on the simulated network.
type admin struct {
	c  *Cluster
	id string
}

func (a *admin) Crash()           { a.c.Kill(a.id) }
func (a *admin) Isolate([]string) { a.c.Net.Isolate(a.id) }
func (a *admin) Heal() {
	a.c.Net.Heal()
	_ = a.Fault(wire.FaultRequest{})
}

// Fault supports the slow disk here; link, CPU and clock faults need a real
// raftnode (the simulated network has no per-link delay).
func (a *admin) Fault(req wire.FaultRequest) error {
	if len(req.Links) > 0 || req.CPUBurn != 0 || req.ClockOffset != "" {
		return fmt.Errorf("localcluster: only fsync_delay is supported")
	}
	d := time.Duration(0)
	if req.FsyncDelay != "" {
		var err error
		if d, err = time.ParseDuration(req.FsyncDelay); err != nil {
			return err
		}
	}
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	if n := a.c.nodes[a.id]; n != nil {
		for _, r := range n.reps {
			r.Node().SetFsyncDelay(d)
		}
	}
	return nil
}
func (a *admin) Transfer(ctx context.Context, to string) error {
	r := a.c.Replica(a.id)
	if r == nil {
		return fmt.Errorf("%s is down", a.id)
	}
	return r.Node().TransferLeadership(ctx, to)
}
