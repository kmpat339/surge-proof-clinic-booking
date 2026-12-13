package core

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Test timings: 10x faster than production so tests finish quickly.
const (
	testHeartbeat = 20 * time.Millisecond
	testElection  = 200 * time.Millisecond
)

// testOpts turns on snapshots in the test cluster. The test state machine's
// state is simply every entry it has applied, so a snapshot is that list.
type testOpts struct {
	snapEvery    int    // compact after this many applied entries (0 = never)
	snapKeep     int    // Config.SnapshotKeep
	segmentBytes int64  // Config.SegmentBytes
	preferred    string // Config.PreferredLeader
}

type testCluster struct {
	t     *testing.T
	opts  testOpts
	net   *SimNetwork
	ids   []string
	dir   string
	mu    sync.Mutex
	nodes map[string]*Node
	logs  map[string][]Entry // what each node's state machine has applied

	// safety monitor: which node was leader in each term
	leaders   map[uint64]string
	violation atomic.Pointer[string]
	stopMon   chan struct{}
	monDone   chan struct{}
}

func newCluster(t *testing.T, size int, seed int64) *testCluster {
	t.Helper()
	return newClusterOpts(t, size, seed, testOpts{})
}

func newClusterOpts(t *testing.T, size int, seed int64, opts testOpts) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, opts: opts, net: NewSimNetwork(seed), dir: t.TempDir(),
		nodes: map[string]*Node{}, logs: map[string][]Entry{},
		leaders: map[uint64]string{}, stopMon: make(chan struct{}), monDone: make(chan struct{}),
	}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.start(id)
	}
	go c.monitor()
	t.Cleanup(c.shutdown)
	return c
}

func (c *testCluster) start(id string) {
	c.t.Helper()
	n, err := NewNode(Config{
		ID: id, Peers: c.ids, DataDir: filepath.Join(c.dir, id),
		HeartbeatInterval: testHeartbeat, ElectionTimeout: testElection,
		SnapshotKeep: c.opts.snapKeep, SegmentBytes: c.opts.segmentBytes,
		PreferredLeader: c.opts.preferred,
	}, c.net.Transport(id))
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.logs[id] = nil // a restarted node rebuilds its state from its snapshot and log
	c.mu.Unlock()
	go func() {
		lastSnap := 0
		for batch := range applied(n) {
			c.mu.Lock()
			for _, e := range batch {
				if e.Type == EntrySnapshot {
					restored, err := decodeTestState(e.Data)
					if err != nil || uint64(len(restored)) != e.Index {
						msg := fmt.Sprintf("%s got a bad snapshot at %d (%d entries, %v)", id, e.Index, len(restored), err)
						c.violation.CompareAndSwap(nil, &msg)
					}
					c.logs[id] = restored
					lastSnap = len(restored)
					continue
				}
				if want := uint64(len(c.logs[id])) + 1; e.Index != want {
					msg := fmt.Sprintf("%s applied index %d, expected %d", id, e.Index, want)
					c.violation.CompareAndSwap(nil, &msg)
				}
				c.logs[id] = append(c.logs[id], e)
			}
			var snap []byte
			applied := len(c.logs[id])
			if c.opts.snapEvery > 0 && applied-lastSnap >= c.opts.snapEvery {
				snap = encodeTestState(c.logs[id])
			}
			c.mu.Unlock()
			if snap != nil && n.Compact(uint64(applied), snap) == nil {
				lastSnap = applied
			}
		}
	}()
}

func encodeTestState(log []Entry) []byte {
	var e encoder
	e.uvarint(uint64(len(log)))
	for _, en := range log {
		e.entry(en)
	}
	return e.b
}

func decodeTestState(b []byte) ([]Entry, error) {
	d := decoder{b: b}
	n := d.uvarint()
	out := make([]Entry, 0, n)
	for i := uint64(0); i < n && d.err == nil; i++ {
		out = append(out, d.entry())
	}
	return out, d.err
}

// applied adapts Applied() into a channel that closes when the node stops.
func applied(n *Node) <-chan []Entry {
	out := make(chan []Entry)
	go func() {
		defer close(out)
		for {
			select {
			case b := <-n.Applied():
				out <- b
			case <-n.Done():
				return
			}
		}
	}()
	return out
}

func (c *testCluster) stop(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		n.Stop()
		if err := n.Err(); err != nil {
			c.t.Errorf("%s stopped with error: %v", id, err)
		}
	}
}

func (c *testCluster) node(id string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *testCluster) shutdown() {
	close(c.stopMon)
	<-c.monDone
	for _, id := range c.ids {
		c.stop(id)
	}
	if v := c.violation.Load(); v != nil {
		c.t.Errorf("SAFETY VIOLATION: %s", *v)
	}
}

// monitor samples every node's status and records a violation if two
// different nodes are ever leader in the same term (Election Safety).
func (c *testCluster) monitor() {
	defer close(c.monDone)
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-c.stopMon:
			return
		case <-tk.C:
		}
		c.mu.Lock()
		for id, n := range c.nodes {
			s := n.Status()
			if s.Role != Leader {
				continue
			}
			if prev, ok := c.leaders[s.Term]; ok && prev != id {
				msg := fmt.Sprintf("two leaders in term %d: %s and %s", s.Term, prev, id)
				c.violation.CompareAndSwap(nil, &msg)
			}
			c.leaders[s.Term] = id
		}
		c.mu.Unlock()
	}
}

// waitLeader waits until exactly one running node believes it is leader and
// returns it.
func (c *testCluster) waitLeader(timeout time.Duration) string {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var found []string
		c.mu.Lock()
		for id, n := range c.nodes {
			if n.Status().Role == Leader {
				found = append(found, id)
			}
		}
		c.mu.Unlock()
		if len(found) == 1 {
			return found[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("no single leader within %v", timeout)
	return ""
}

// propose sends data to whoever is leader, retrying through elections.
func (c *testCluster) propose(data []byte, timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		var leader *Node
		for _, n := range c.nodes {
			if n.Status().Role == Leader {
				leader = n
			}
		}
		c.mu.Unlock()
		if leader == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		idx, _, err := leader.Propose(ctx, data)
		cancel()
		if err == nil {
			return idx, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, fmt.Errorf("propose timed out")
}

// commit proposes data and waits until it is actually committed (applied by
// the leader that accepted it). Being appended to a leader's log is NOT the
// same as committed: that leader can lose leadership and the entry can be
// overwritten. Real clients face the same thing, which is why booking
// requests carry idempotency keys and are retried.
func (c *testCluster) commit(data []byte, timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		idx, err := c.propose(data, time.Until(deadline))
		if err != nil {
			return 0, err
		}
		wait := time.Now().Add(10 * testElection) // a large backlog may still be replicating
		for time.Now().Before(wait) {
			c.mu.Lock()
			var got []byte
			found := false
			for _, l := range c.logs {
				if uint64(len(l)) >= idx {
					got, found = l[idx-1].Data, true
					break
				}
			}
			c.mu.Unlock()
			if found {
				if bytes.Equal(got, data) {
					return idx, nil
				}
				break // a different entry committed at idx: our write was lost; retry
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	return 0, fmt.Errorf("commit of %q timed out", data)
}

// waitApplied waits until every listed node has applied at least index.
func (c *testCluster) waitApplied(index uint64, timeout time.Duration, ids ...string) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		c.mu.Lock()
		for _, id := range ids {
			if uint64(len(c.logs[id])) < index {
				ok = false
			}
		}
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		c.t.Logf("%s applied %d", id, len(c.logs[id]))
	}
	c.t.Fatalf("nodes did not apply index %d within %v", index, timeout)
}

// checkLogs verifies State Machine Safety: no two nodes ever applied
// different entries at the same index.
func (c *testCluster) checkLogs() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.ids {
		for _, b := range c.ids {
			la, lb := c.logs[a], c.logs[b]
			for i := 0; i < len(la) && i < len(lb); i++ {
				if la[i].Term != lb[i].Term || la[i].Type != lb[i].Type || !bytes.Equal(la[i].Data, lb[i].Data) {
					c.t.Fatalf("%s and %s applied different entries at index %d: %v vs %v", a, b, i+1, la[i], lb[i])
				}
			}
		}
	}
}

// countData counts how many times each payload appears in a node's applied log.
func (c *testCluster) countData(id string) map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int{}
	for _, e := range c.logs[id] {
		if e.Type == EntryNormal {
			out[string(e.Data)]++
		}
	}
	return out
}

// ---------------------------------------------------------------- tests

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3, 1)
	leader := c.waitLeader(3 * time.Second)
	// Leadership should be stable when nothing fails.
	time.Sleep(5 * testElection)
	if again := c.waitLeader(time.Second); again != leader {
		t.Fatalf("leader changed from %s to %s with no failures", leader, again)
	}
}

func TestReplicatesConcurrentProposals(t *testing.T) {
	c := newCluster(t, 3, 2)
	c.waitLeader(3 * time.Second)
	const workers, each = 20, 50
	var wg sync.WaitGroup
	var maxIdx atomic.Uint64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				idx, err := c.propose([]byte(fmt.Sprintf("w%d-%d", w, i)), 5*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				for {
					cur := maxIdx.Load()
					if idx <= cur || maxIdx.CompareAndSwap(cur, idx) {
						break
					}
				}
			}
		}(w)
	}
	wg.Wait()
	c.waitApplied(maxIdx.Load(), 5*time.Second, c.ids...)
	c.checkLogs()
	if got := len(c.countData("n1")); got != workers*each {
		t.Fatalf("applied %d distinct proposals, want %d", got, workers*each)
	}
}

func TestLeaderCrashFailoverAndRejoin(t *testing.T) {
	c := newCluster(t, 3, 3)
	old := c.waitLeader(3 * time.Second)
	// commit (not propose): only COMMITTED entries are guaranteed to survive
	// the leader's crash. An entry the leader appended but never replicated is
	// correctly lost when it dies.
	for i := 0; i < 100; i++ {
		if _, err := c.commit([]byte(fmt.Sprintf("before-%d", i)), 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	killed := time.Now()
	c.stop(old)
	newLeader := c.waitLeader(5 * time.Second)
	if newLeader == old {
		t.Fatal("stopped node is still leader")
	}
	var last uint64
	for i := 0; i < 100; i++ {
		idx, err := c.commit([]byte(fmt.Sprintf("after-%d", i)), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			t.Logf("failover: first write accepted %v after killing the leader", time.Since(killed).Round(time.Millisecond))
		}
		last = idx
	}
	c.start(old) // restart from its WAL
	c.waitApplied(last, 5*time.Second, c.ids...)
	c.checkLogs()
	// Every committed write must be on the restarted node. (A retried propose
	// can legitimately appear twice; Raft does not deduplicate. Missing is the bug.)
	counts := c.countData(old)
	for i := 0; i < 100; i++ {
		if counts[fmt.Sprintf("before-%d", i)] == 0 || counts[fmt.Sprintf("after-%d", i)] == 0 {
			t.Fatalf("restarted node is missing committed entry %d", i)
		}
	}
}

func TestFollowerCrashDoesNotStopWrites(t *testing.T) {
	c := newCluster(t, 3, 4)
	leader := c.waitLeader(3 * time.Second)
	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.stop(follower)
	var last uint64
	for i := 0; i < 200; i++ {
		idx, err := c.propose([]byte(fmt.Sprintf("x%d", i)), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		last = idx
	}
	var alive []string
	for _, id := range c.ids {
		if id != follower {
			alive = append(alive, id)
		}
	}
	c.waitApplied(last, 3*time.Second, alive...)
	if c.waitLeader(time.Second) != leader {
		t.Fatal("leader changed although only a follower failed")
	}
	c.start(follower)
	c.waitApplied(last, 5*time.Second, c.ids...)
	c.checkLogs()
}

// R3 in the proposal: cut the leader off. CheckQuorum must make it step down,
// the majority must elect a new leader, and the old leader's lease must have
// expired before the new leader exists.
func TestPartitionedLeaderStepsDownAndLeaseHolds(t *testing.T) {
	c := newCluster(t, 3, 5)
	old := c.waitLeader(3 * time.Second)
	if _, err := c.propose([]byte("x"), time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * testHeartbeat) // let the lease be established
	oldStatus := c.node(old).Status()
	if !oldStatus.LeaseValid(time.Now()) {
		t.Fatalf("leader has no valid lease: %+v", oldStatus)
	}
	c.net.Isolate(old)
	leaseAtCut := c.node(old).Status().LeaseUntil

	var newLeader string
	deadline := time.Now().Add(5 * time.Second)
	for newLeader == "" && time.Now().Before(deadline) {
		for _, id := range c.ids {
			if id != old && c.node(id).Status().Role == Leader {
				newLeader = id
			}
		}
		time.Sleep(time.Millisecond)
	}
	electedAt := time.Now()
	if newLeader == "" {
		t.Fatal("majority side did not elect a leader")
	}
	if electedAt.Before(leaseAtCut) {
		t.Fatalf("LEASE VIOLATION: new leader elected at %v, before old lease ended at %v", electedAt, leaseAtCut)
	}
	t.Logf("new leader %v after old lease expired", electedAt.Sub(leaseAtCut).Round(time.Millisecond))

	// CheckQuorum: the isolated leader stops believing it leads.
	deadline = time.Now().Add(3 * testElection)
	for c.node(old).Status().Role == Leader {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader did not step down (CheckQuorum)")
		}
		time.Sleep(5 * time.Millisecond)
	}

	c.net.Heal()
	idx, err := c.commit([]byte("after-heal"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 3*time.Second, c.ids...)
	c.checkLogs()
}

// Pre-Vote: a follower cut off for a long time must not disrupt the healthy
// leader when it comes back.
func TestPreVotePreventsDisruption(t *testing.T) {
	c := newCluster(t, 3, 6)
	leader := c.waitLeader(3 * time.Second)
	term := c.node(leader).Status().Term
	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.net.Isolate(follower)
	time.Sleep(10 * testElection) // without Pre-Vote it would bump its term ~5 times here
	if ft := c.node(follower).Status().Term; ft != term {
		t.Fatalf("isolated follower inflated its term from %d to %d", term, ft)
	}
	c.net.Heal()
	time.Sleep(5 * testElection)
	s := c.node(leader).Status()
	if s.Role != Leader || s.Term != term {
		t.Fatalf("rejoining follower disrupted the leader: %+v", s)
	}
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, 3, 7)
	leader := c.waitLeader(3 * time.Second)
	idx, err := c.propose([]byte("x"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, time.Second, leader)
	ri, err := c.node(leader).ReadIndex(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if ri < idx {
		t.Fatalf("read index %d is behind a completed write at %d", ri, idx)
	}
	for _, id := range c.ids {
		if id != leader {
			if _, err := c.node(id).ReadIndex(context.Background()); !IsNotLeader(err) {
				t.Fatalf("follower ReadIndex: want NotLeaderError, got %v", err)
			}
		}
	}
	// An isolated leader must not confirm a read.
	c.net.Isolate(leader)
	ctx, cancel := context.WithTimeout(context.Background(), 3*testElection)
	defer cancel()
	if _, err := c.node(leader).ReadIndex(ctx); err == nil {
		t.Fatal("isolated leader confirmed a read")
	}
}

// Chaos: random crashes, restarts, partitions, message loss and reordering
// while clients keep writing. Afterwards every node must have applied the same
// log, and every write acknowledged as committed must be in it exactly once.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	for seed := chaosSeedStart; seed < chaosSeedStart+chaosSeeds; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { runChaos(t, seed) })
	}
}

// The same chaos with aggressive snapshots: nodes compact every 25 entries,
// keep almost nothing below a snapshot, and use tiny WAL segments, so
// restarts recover from snapshots and lagging nodes need InstallSnapshot.
func TestChaosWithSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	for seed := chaosSeedStart; seed < chaosSeedStart+chaosSeeds; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			c := runChaosOpts(t, seed, testOpts{snapEvery: 25, snapKeep: 5, segmentBytes: 4096})
			var sent, installed uint64
			for _, id := range c.ids {
				s := c.node(id).Status()
				sent += s.SnapshotsSent
				installed += s.SnapshotsInstalled
			}
			t.Logf("seed %d: %d snapshots sent, %d installed", seed, sent, installed)
		})
	}
}

func runChaos(t *testing.T, seed int64) { runChaosOpts(t, seed, testOpts{}) }

func runChaosOpts(t *testing.T, seed int64, opts testOpts) *testCluster {
	c := newClusterOpts(t, 3, seed, opts)
	c.net.SetDropRate(0.05)
	c.net.SetDelay(0, 8*time.Millisecond)
	c.waitLeader(5 * time.Second)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var proposed sync.Map // payload -> true
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				p := fmt.Sprintf("s%d-w%d-%d", seed, w, i)
				if _, err := c.propose([]byte(p), 300*time.Millisecond); err == nil {
					proposed.Store(p, true)
				}
			}
		}(w)
	}

	rng := rand.New(rand.NewSource(seed))
	down := map[string]bool{}
	end := time.Now().Add(4 * time.Second)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(100+rng.Intn(200)) * time.Millisecond)
		id := c.ids[rng.Intn(len(c.ids))]
		switch rng.Intn(4) {
		case 0: // crash (keep a majority up)
			if !down[id] && len(down) == 0 {
				c.stop(id)
				down[id] = true
			}
		case 1: // restart
			for d := range down {
				c.start(d)
				delete(down, d)
			}
		case 2:
			c.net.Isolate(id)
		case 3:
			c.net.Heal()
		}
	}
	close(stop)
	wg.Wait()

	// Recover everything and let the cluster converge.
	c.net.Heal()
	c.net.SetDropRate(0)
	for d := range down {
		c.start(d)
	}
	idx, err := c.commit([]byte("final"), 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 10*time.Second, c.ids...)
	c.checkLogs()

	// Note: we deliberately do NOT assert "each payload applied once". Raft
	// guarantees every node applies the SAME log, not that each request is in
	// it once: a client that retries a write which actually committed creates
	// a duplicate entry. Deduplication is the booking layer's job (idempotency
	// keys stored in the replicated state machine).

	c.mu.Lock()
	applied, terms := len(c.logs["n1"]), len(c.leaders)
	c.mu.Unlock()
	t.Logf("seed %d: %d entries applied, %d terms had a leader", seed, applied, terms)
	return c
}

// A follower that misses entries the leader has compacted away catches up
// through InstallSnapshot, and a later restart recovers from its own snapshot.
func TestSnapshotCatchUpAndRestart(t *testing.T) {
	c := newClusterOpts(t, 3, 8, testOpts{snapEvery: 20, snapKeep: 5, segmentBytes: 2048})
	leader := c.waitLeader(3 * time.Second)
	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.stop(follower)
	var last uint64
	for i := 0; i < 150; i++ {
		idx, err := c.commit([]byte(fmt.Sprintf("e%d", i)), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		last = idx
	}
	if s := c.node(c.waitLeader(time.Second)).Status(); s.SnapshotIndex == 0 {
		t.Fatal("leader never took a snapshot")
	}
	c.start(follower)
	c.waitApplied(last, 5*time.Second, c.ids...)
	c.checkLogs()
	if s := c.node(follower).Status(); s.SnapshotsInstalled == 0 {
		t.Fatalf("%s caught up without installing a snapshot; status %+v", follower, s)
	}
	segs, _ := listSegments(filepath.Join(c.dir, c.waitLeader(time.Second)))
	if len(segs) > 5 {
		t.Fatalf("leader kept %d WAL segments; compaction is not deleting them", len(segs))
	}

	// Restart everyone: each node starts from its snapshot plus the log after it.
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
		if s := c.node(id).Status(); s.SnapshotIndex == 0 {
			t.Fatalf("%s restarted without a snapshot", id)
		}
	}
	idx, err := c.commit([]byte("after-restart"), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 5*time.Second, c.ids...)
	c.checkLogs()
}

// Chaos seeds: 3 by default; raise chaosSeeds locally for a longer soak.
var (
	chaosSeedStart int64 = 100
	chaosSeeds     int64 = 3
)

// Leadership transfer moves leadership to the chosen node much faster than an
// election timeout, keeps every committed entry, and the old leader drops its
// lease before the new leader can exist.
func TestLeadershipTransfer(t *testing.T) {
	c := newCluster(t, 3, 11)
	old := c.waitLeader(3 * time.Second)
	for i := 0; i < 20; i++ {
		if _, err := c.commit([]byte(fmt.Sprintf("before-%d", i)), 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	var target string
	for _, id := range c.ids {
		if id != old {
			target = id
			break
		}
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*testElection)
	defer cancel()
	if err := c.node(old).TransferLeadership(ctx, target); err != nil {
		t.Fatal(err)
	}
	if s := c.node(old).Status(); s.LeaseValid(time.Now()) {
		t.Fatal("old leader still claims a lease after handing over")
	}
	if got := c.waitLeader(time.Second); got != target {
		t.Fatalf("leader is %s, want %s", got, target)
	}
	took := time.Since(start)
	if took >= testElection {
		t.Fatalf("transfer took %v; an election timeout is %v", took, testElection)
	}
	idx, err := c.commit([]byte("after"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 3*time.Second, c.ids...)
	c.checkLogs()
	t.Logf("transfer %s -> %s took %v", old, target, took.Round(time.Microsecond))
}

// A follower that missed entries is brought up to date before it is told
// to campaign, so it wins (an out-of-date node could not get votes).
func TestTransferToLaggingFollower(t *testing.T) {
	c := newCluster(t, 3, 12)
	leader := c.waitLeader(3 * time.Second)
	var lagging string
	for _, id := range c.ids {
		if id != leader {
			lagging = id
			break
		}
	}
	c.stop(lagging)
	for i := 0; i < 50; i++ {
		if _, err := c.commit([]byte(fmt.Sprintf("e%d", i)), 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	c.start(lagging)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.node(leader).TransferLeadership(ctx, lagging); err != nil {
		t.Fatal(err)
	}
	if got := c.waitLeader(time.Second); got != lagging {
		t.Fatalf("leader is %s, want %s", got, lagging)
	}
	idx, err := c.commit([]byte("after"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 3*time.Second, c.ids...)
	c.checkLogs()
}

// If the target is down and behind, it is never told to campaign: the
// transfer gives up after an election timeout, and the leader keeps its lease.
func TestTransferToDeadNodeTimesOut(t *testing.T) {
	c := newCluster(t, 3, 13)
	leader := c.waitLeader(3 * time.Second)
	var dead string
	for _, id := range c.ids {
		if id != leader {
			dead = id
			break
		}
	}
	c.stop(dead)
	if _, err := c.commit([]byte("dead-node-misses-this"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*testElection)
	defer cancel()
	if err := c.node(leader).TransferLeadership(ctx, dead); err == nil {
		t.Fatal("transfer to a stopped node reported success")
	}
	if _, err := c.commit([]byte("after-failed-transfer"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * testHeartbeat)
	if s := c.node(leader).Status(); s.Role != Leader || !s.LeaseValid(time.Now()) {
		t.Fatalf("leader lost its lease although no transfer election could start: %+v", s)
	}
}

// Once MsgTimeoutNow has gone out, a transfer election may start at any
// time, so a leader whose transfer then times out must never trust its lease
// again in that term. (Here the target is cut off and never gets it.)
func TestTransferAfterTimeoutNowDropsLeaseForTheTerm(t *testing.T) {
	c := newCluster(t, 3, 15)
	leader := c.waitLeader(3 * time.Second)
	var target string
	for _, id := range c.ids {
		if id != leader {
			target = id
			break
		}
	}
	time.Sleep(3 * testHeartbeat) // target is caught up, so TimeoutNow goes out at once
	c.net.Isolate(target)
	term := c.node(leader).Status().Term
	ctx, cancel := context.WithTimeout(context.Background(), 2*testElection)
	defer cancel()
	if err := c.node(leader).TransferLeadership(ctx, target); err == nil {
		t.Fatal("transfer to an isolated node reported success")
	}
	time.Sleep(3 * testHeartbeat)
	if s := c.node(leader).Status(); s.Role == Leader && s.Term == term && s.LeaseValid(time.Now()) {
		t.Fatal("leader trusted its lease again in the term of a transfer election")
	}
	c.net.Heal()
	if _, err := c.commit([]byte("still-works"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
}

// With a preferred leader, leadership settles on it, moves away when it
// crashes, and comes back once it has recovered and caught up.
func TestPreferredLeader(t *testing.T) {
	c := newClusterOpts(t, 3, 14, testOpts{preferred: "n2"})
	deadline := time.Now().Add(5 * time.Second)
	for c.waitLeader(3*time.Second) != "n2" {
		if time.Now().After(deadline) {
			t.Fatal("leadership never moved to the preferred node")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.stop("n2")
	if got := c.waitLeader(3 * time.Second); got == "n2" {
		t.Fatal("stopped node still leader")
	}
	if _, err := c.commit([]byte("while-n2-down"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	c.start("n2")
	deadline = time.Now().Add(5 * time.Second)
	for c.waitLeader(3*time.Second) != "n2" {
		if time.Now().After(deadline) {
			t.Fatal("leadership did not return to the preferred node")
		}
		time.Sleep(10 * time.Millisecond)
	}
	idx, err := c.commit([]byte("after"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.waitApplied(idx, 3*time.Second, c.ids...)
	c.checkLogs()
}
