package core

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync/atomic"
	"time"
)

// Design: a single event loop owns ALL Raft state (term, log, roles, progress).
// Everything else talks to it through channels: incoming messages, client
// proposals, read requests, timer ticks, and "fsync finished" notifications
// from the disk goroutine. One owner means no locks on Raft state and no
// interleavings to reason about; this is the same structure etcd's raft uses.

var (
	// ErrStopped is returned after Stop.
	ErrStopped = errors.New("core: node stopped")
	// ErrDiskFailed means the WAL could not be written; the node halts, because
	// continuing without durability would break Raft's safety argument.
	ErrDiskFailed = errors.New("core: disk write failed")
)

// NotLeaderError is returned when a request reaches a node that is not the
// leader. Leader is the node's best guess of who is ("" if unknown).
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "core: not the leader (leader unknown)"
	}
	return "core: not the leader; try " + e.Leader
}

// IsNotLeader reports whether err is a NotLeaderError.
func IsNotLeader(err error) bool {
	var nl *NotLeaderError
	return errors.As(err, &nl)
}

// Status is a read-only snapshot of a node, safe to read from any goroutine.
type Status struct {
	ID         string
	Role       Role
	Term       uint64
	Leader     string
	Commit     uint64
	LastIndex  uint64
	LeaseUntil time.Time // leader only: no other leader can exist before this
	// CommittedInTerm is true once the leader has committed an entry from its
	// own term (its no-op). Before that it does not know the full commit index.
	CommittedInTerm bool
	// TermStart is the index of this leader's no-op (leader only). Every write
	// any earlier leader acknowledged is at or before it.
	TermStart uint64
	// FollowerMatch is, on the leader, the highest log index known to be
	// stored on each follower (LastIndex - match = how far behind it is).
	FollowerMatch map[string]uint64
	Elections     uint64 // elections this node started
	LeaderChanges uint64 // times this node saw a new leader
}

// LeaseValid reports whether the leader can answer reads from its own state
// right now without asking a majority.
func (s Status) LeaseValid(now time.Time) bool {
	return s.Role == Leader && s.CommittedInTerm && now.Before(s.LeaseUntil)
}

type proposal struct {
	data []byte
	resp chan proposeResult
}

type proposeResult struct {
	index, term uint64
	err         error
}

type readRequest struct {
	resp chan readResult
}

type readResult struct {
	index uint64
	err   error
}

// pendingAck is a follower response held back until the entries it
// acknowledges are durable.
type pendingAck struct {
	seq uint64
	msg Message
}

type replState uint8

const (
	probe     replState = iota // don't know where the follower's log matches; one message at a time
	replicate                  // matched; stream entries optimistically (pipelining)
)

// progress is the leader's view of one follower.
type progress struct {
	match, next  uint64
	state        replState
	paused       bool     // probe: waiting for the answer to the last probe
	inflight     []uint64 // replicate: last index of each unacknowledged message
	recentActive bool     // heard from since the last CheckQuorum check
	ackCtx       uint64   // highest round counter it echoed back
	lastProgress time.Time
}

// Node is one Raft server.
type Node struct {
	cfg    Config
	tr     Transport
	disk   *disk
	quorum int
	rng    *rand.Rand

	// --- owned by the event loop ---
	hs        HardState
	role      Role
	leader    string
	log       []Entry // log[0] is a sentinel {Index:0, Term:0}
	commit    uint64
	delivered uint64 // highest index handed to the state machine
	votes     map[string]bool

	electionElapsed  time.Duration
	electionTimeout  time.Duration // randomized per reset
	heartbeatElapsed time.Duration
	quorumElapsed    time.Duration
	lastLeaderSeen   time.Time // when we last heard from a valid leader (zero = never)
	startedAt        time.Time

	progress    map[string]*progress
	termStart   uint64      // index of our no-op while leader
	appendTimes []seqIndexT // leader: when each appended batch entered the log (for OnCommit)
	// Leases: every message from the leader carries the current round number
	// (ctx); roundSent records when each round started.
	ctx        uint64
	roundSent  map[uint64]time.Time
	leaseUntil time.Time

	readsWaiting  []readRequest // waiting for a round that has not started yet
	readsInFlight []readRequest // waiting for round readRound
	readRound     uint64
	readIndex     uint64

	diskSeq     uint64     // last op handed to the disk goroutine
	durableIdx  uint64     // log index known durable on this node
	seqIndex    []seqIndex // op seq -> log length after that op (leader self-match)
	pendingAcks []pendingAck

	elections, leaderChanges uint64

	// --- channels ---
	propC   chan proposal
	readC   chan readRequest
	applyC  chan []Entry
	stopC   chan struct{}
	doneC   chan struct{}
	status  atomic.Pointer[Status]
	stopErr atomic.Pointer[error]
}

type seqIndex struct{ seq, index uint64 }

type seqIndexT struct {
	index uint64
	at    time.Time
}

// tick is the event loop's clock resolution for election and heartbeat timers.
const tick = 10 * time.Millisecond

// NewNode recovers the node from its WAL and starts it.
// The caller must read Applied() continuously and eventually call Stop.
func NewNode(cfg Config, tr Transport) (*Node, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	wal, rec, err := OpenWAL(cfg.DataDir, cfg.Fsync)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:       cfg,
		tr:        tr,
		disk:      newDisk(wal, cfg.OnFsync),
		quorum:    len(cfg.Peers)/2 + 1,
		rng:       rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.ID))<<32 ^ int64(hashString(cfg.ID)))),
		hs:        rec.HardState,
		role:      Follower,
		log:       append([]Entry{{}}, rec.Entries...),
		roundSent: make(map[uint64]time.Time),
		propC:     make(chan proposal, 4096),
		readC:     make(chan readRequest, 4096),
		applyC:    make(chan []Entry, 1024),
		stopC:     make(chan struct{}),
		doneC:     make(chan struct{}),
	}
	n.durableIdx = n.lastIndex()
	n.startedAt = time.Now()
	n.resetElectionTimer()
	n.publish()
	go n.run()
	return n, nil
}

func hashString(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// Applied delivers committed entries, in log order, exactly once per node
// lifetime. After a restart, delivery starts again from index 1: with no
// snapshots, the state machine is rebuilt by replaying the committed log.
func (n *Node) Applied() <-chan []Entry { return n.applyC }

// Status returns the latest snapshot of this node.
func (n *Node) Status() Status { return *n.status.Load() }

// Done is closed when the node has stopped.
func (n *Node) Done() <-chan struct{} { return n.doneC }

// Err returns why the node stopped (nil after a normal Stop).
func (n *Node) Err() error {
	if p := n.stopErr.Load(); p != nil {
		return *p
	}
	return nil
}

// Stop shuts the node down and closes its WAL. It does not close the transport.
func (n *Node) Stop() {
	select {
	case <-n.stopC:
	default:
		close(n.stopC)
	}
	<-n.doneC
}

// Propose appends data to the log if this node is the leader. It returns as
// soon as the entry is in the leader's log (not when it commits); the caller
// learns about the commit from Applied(). If leadership is lost the entry may
// never commit, so callers must time out and retry idempotently.
func (n *Node) Propose(ctx context.Context, data []byte) (index, term uint64, err error) {
	p := proposal{data: data, resp: make(chan proposeResult, 1)}
	select {
	case n.propC <- p:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-n.doneC:
		return 0, 0, ErrStopped
	}
	select {
	case r := <-p.resp:
		return r.index, r.term, r.err
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-n.doneC:
		return 0, 0, ErrStopped
	}
}

// ReadIndex returns a commit index that is safe to read at: once the state
// machine has applied up to it, a read reflects every write that completed
// before ReadIndex was called (linearizable). It costs one heartbeat round to
// confirm this node is still the leader (Raft thesis §6.4). Callers with a
// valid lease (Status.LeaseValid) can skip it.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	r := readRequest{resp: make(chan readResult, 1)}
	select {
	case n.readC <- r:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.doneC:
		return 0, ErrStopped
	}
	select {
	case res := <-r.resp:
		return res.index, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.doneC:
		return 0, ErrStopped
	}
}

// ---------------------------------------------------------------- event loop

func (n *Node) run() {
	defer close(n.doneC)
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	defer func() {
		n.failPending(ErrStopped)
		if err := n.disk.close(); err != nil && n.Err() == nil {
			n.stopErr.Store(&err)
		}
	}()

	for {
		select {
		case <-n.stopC:
			return
		case m := <-n.tr.Recv():
			n.step(m)
		case p := <-n.propC:
			n.handleProposals(p)
		case r := <-n.readC:
			n.handleRead(r)
		case <-n.disk.notify:
			if errp := n.disk.err.Load(); errp != nil {
				err := fmt.Errorf("%w: %v", ErrDiskFailed, *errp)
				n.stopErr.Store(&err)
				return
			}
			n.onDurable()
		case <-ticker.C:
			n.tick(tick)
		}
		n.deliverCommitted()
		n.publish()
	}
}

func (n *Node) publish() {
	s := &Status{
		ID: n.cfg.ID, Role: n.role, Term: n.hs.Term, Leader: n.leader,
		Commit: n.commit, LastIndex: n.lastIndex(), LeaseUntil: n.leaseUntil,
		CommittedInTerm: n.role == Leader && n.term(n.commit) == n.hs.Term,
		TermStart:       n.termStart,
		Elections:       n.elections, LeaderChanges: n.leaderChanges,
	}
	if n.role != Leader {
		s.LeaseUntil = time.Time{}
		s.TermStart = 0
	} else {
		s.FollowerMatch = make(map[string]uint64, len(n.progress))
		for id, pr := range n.progress {
			s.FollowerMatch[id] = pr.match
		}
	}
	n.status.Store(s)
}

func (n *Node) deliverCommitted() {
	if n.delivered >= n.commit {
		return
	}
	batch := make([]Entry, n.commit-n.delivered)
	copy(batch, n.log[n.delivered+1:n.commit+1])
	select {
	case n.applyC <- batch:
		n.delivered = n.commit
	case <-n.stopC:
	}
}

// ---------------------------------------------------------------- log helpers

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }

func (n *Node) term(i uint64) uint64 {
	if i >= uint64(len(n.log)) {
		return 0
	}
	return n.log[i].Term
}

func (n *Node) lastTerm() uint64 { return n.term(n.lastIndex()) }

// logUpToDate implements the election restriction (§5.4.1): vote only for a
// candidate whose log is at least as up-to-date as ours, so a new leader
// always holds every committed entry.
func (n *Node) logUpToDate(lastIdx, lastTerm uint64) bool {
	return lastTerm > n.lastTerm() || (lastTerm == n.lastTerm() && lastIdx >= n.lastIndex())
}

// appendLocal adds entries to the in-memory log and queues them for disk.
// truncFrom > 0 first drops everything from that index on.
func (n *Node) appendLocal(truncFrom uint64, es []Entry) {
	if truncFrom > 0 {
		if truncFrom <= n.commit {
			panic(fmt.Sprintf("raft %s: SAFETY VIOLATION: truncating committed index %d (commit=%d)", n.cfg.ID, truncFrom, n.commit))
		}
		n.log = n.log[:truncFrom]
		if n.durableIdx >= truncFrom {
			n.durableIdx = truncFrom - 1
		}
	}
	n.log = append(n.log, es...)
	if n.role == Leader && n.cfg.OnCommit != nil {
		n.appendTimes = append(n.appendTimes, seqIndexT{index: n.lastIndex(), at: time.Now()})
	}
	n.diskSeq++
	n.seqIndex = append(n.seqIndex, seqIndex{seq: n.diskSeq, index: n.lastIndex()})
	n.disk.ops <- diskOp{seq: n.diskSeq, truncFrom: truncFrom, entries: es}
}

// saveHardState makes term and vote durable before returning.
func (n *Node) saveHardState() {
	hs := n.hs
	n.diskSeq++
	n.seqIndex = append(n.seqIndex, seqIndex{seq: n.diskSeq, index: n.lastIndex()})
	done := make(chan error, 1)
	n.disk.ops <- diskOp{seq: n.diskSeq, hs: &hs, sync: done}
	if err := <-done; err != nil {
		// Without a durable vote we could vote twice in a term. Halt.
		panic(fmt.Sprintf("raft %s: cannot persist hard state: %v", n.cfg.ID, err))
	}
	n.onDurable()
}

// onDurable runs when the disk goroutine has made more ops durable.
func (n *Node) onDurable() {
	done := n.disk.done.Load()
	i := 0
	for ; i < len(n.seqIndex) && n.seqIndex[i].seq <= done; i++ {
		n.durableIdx = n.seqIndex[i].index
	}
	n.seqIndex = n.seqIndex[i:]

	// Release follower acknowledgements whose entries are now on disk.
	j := 0
	for ; j < len(n.pendingAcks) && n.pendingAcks[j].seq <= done; j++ {
		n.tr.Send(n.pendingAcks[j].msg)
	}
	n.pendingAcks = n.pendingAcks[j:]

	if n.role == Leader {
		n.maybeCommit()
	}
}

// ---------------------------------------------------------------- timers

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTimeout + time.Duration(n.rng.Int63n(int64(n.cfg.ElectionTimeout)))
}

func (n *Node) tick(d time.Duration) {
	if n.role == Leader {
		n.heartbeatElapsed += d
		if n.heartbeatElapsed >= n.cfg.HeartbeatInterval {
			n.heartbeatElapsed = 0
			n.broadcastHeartbeat()
		}
		n.quorumElapsed += d
		if n.quorumElapsed >= n.cfg.ElectionTimeout {
			n.quorumElapsed = 0
			n.checkQuorum()
		}
		return
	}
	n.electionElapsed += d
	if n.electionElapsed >= n.electionTimeout {
		n.startElection()
	}
}

// inLeaderLease reports whether we heard from a valid leader less than one
// (minimum) election timeout ago. Such a node refuses to vote or pre-vote for
// anyone else. This is what makes leader leases safe: while a majority is
// "in lease", no new leader can be elected (Raft thesis §4.2.3, §6.4.1).
func (n *Node) inLeaderLease() bool {
	if n.cfg.DisableCheckQuorum {
		return false
	}
	if n.role == Leader {
		return true // CheckQuorum makes us step down if a majority stops answering
	}
	if time.Since(n.startedAt) < n.cfg.ElectionTimeout {
		// We just restarted and forgot when we last heard from a leader. A lease
		// granted before the crash may still be running, so act as if we are in it.
		return true
	}
	return n.leader != "" && !n.lastLeaderSeen.IsZero() &&
		time.Since(n.lastLeaderSeen) < n.cfg.ElectionTimeout
}

// ---------------------------------------------------------------- roles

func (n *Node) becomeFollower(term uint64, leader string) {
	if term > n.hs.Term {
		n.hs.Term = term
		n.hs.Vote = ""
		n.saveHardState()
	}
	wasLeader := n.role == Leader
	if n.role != Follower {
		n.cfg.Logf("%s: -> follower (term %d, leader %q)", n.cfg.ID, n.hs.Term, leader)
	}
	n.role = Follower
	n.setLeader(leader)
	n.resetElectionTimer()
	if wasLeader {
		n.leaseUntil = time.Time{}
		n.progress = nil
		n.appendTimes = nil
		n.failReads(&NotLeaderError{Leader: leader})
	}
}

func (n *Node) setLeader(id string) {
	if id != "" && id != n.leader {
		n.leaderChanges++
		n.lastLeaderSeen = time.Now()
	}
	n.leader = id
}

func (n *Node) startElection() {
	if n.cfg.DisablePreVote {
		n.becomeCandidate()
		return
	}
	n.becomePreCandidate()
}

// becomePreCandidate asks "would you vote for me in term+1?" WITHOUT raising
// anyone's term. A node cut off from the cluster keeps failing pre-votes, so
// when it reconnects it has not inflated its term and cannot force the healthy
// leader to step down (Raft thesis §9.6).
func (n *Node) becomePreCandidate() {
	n.role = PreCandidate
	n.leader = ""
	n.votes = map[string]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	n.cfg.Logf("%s: -> pre-candidate (term %d)", n.cfg.ID, n.hs.Term)
	if n.quorum == 1 {
		n.becomeCandidate()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.tr.Send(Message{Type: MsgPreVote, From: n.cfg.ID, To: p, Term: n.hs.Term + 1,
				Index: n.lastIndex(), LogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) becomeCandidate() {
	n.role = Candidate
	n.leader = ""
	n.hs.Term++
	n.hs.Vote = n.cfg.ID
	n.saveHardState() // our vote for ourselves must be durable before asking others
	n.votes = map[string]bool{n.cfg.ID: true}
	n.elections++
	n.resetElectionTimer()
	n.cfg.Logf("%s: -> candidate (term %d)", n.cfg.ID, n.hs.Term)
	if n.quorum == 1 {
		n.becomeLeader()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.tr.Send(Message{Type: MsgVote, From: n.cfg.ID, To: p, Term: n.hs.Term,
				Index: n.lastIndex(), LogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.setLeader(n.cfg.ID)
	n.heartbeatElapsed = 0
	n.quorumElapsed = 0
	n.leaseUntil = time.Time{}
	n.ctx++
	n.roundSent = map[uint64]time.Time{n.ctx: time.Now()}
	n.appendTimes = nil
	n.progress = make(map[string]*progress)
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.progress[p] = &progress{next: n.lastIndex() + 1, state: probe, lastProgress: time.Now()}
		}
	}
	n.cfg.Logf("%s: -> LEADER (term %d)", n.cfg.ID, n.hs.Term)
	// Commit a no-op from our own term; that also commits every earlier entry.
	n.termStart = n.lastIndex() + 1
	n.appendLocal(0, []Entry{{Index: n.termStart, Term: n.hs.Term, Type: EntryNoop}})
	n.broadcastAppend()
	n.maybeCommit() // single-node cluster
}

// ---------------------------------------------------------------- message dispatch

func (n *Node) step(m Message) {
	if m.To != n.cfg.ID {
		return
	}
	switch {
	case m.Term > n.hs.Term:
		switch m.Type {
		case MsgPreVote:
			// A pre-vote never changes our term; it is only a question.
		case MsgPreVoteResp:
			if m.Reject {
				// The responder is in a higher term than we are; catch up.
				n.becomeFollower(m.Term, "")
				return
			}
			// A granted pre-vote echoes the term we asked about; nothing to update.
		case MsgVote:
			if n.inLeaderLease() {
				// We heard from a live leader recently; this candidate is probably a
				// node that was cut off. Ignore it entirely (don't even bump our term).
				return
			}
			n.becomeFollower(m.Term, "")
		case MsgApp, MsgHeartbeat:
			n.becomeFollower(m.Term, m.From)
		default:
			n.becomeFollower(m.Term, "")
		}
	case m.Term < n.hs.Term:
		switch m.Type {
		case MsgApp, MsgHeartbeat:
			// A deposed leader is still talking. Tell it our term so it steps down.
			n.tr.Send(Message{Type: MsgAppResp, From: n.cfg.ID, To: m.From, Term: n.hs.Term, Reject: true, Index: m.Index})
		case MsgPreVote:
			n.tr.Send(Message{Type: MsgPreVoteResp, From: n.cfg.ID, To: m.From, Term: n.hs.Term, Reject: true})
		}
		return // everything else from an old term is stale
	}

	switch m.Type {
	case MsgApp:
		n.followLeader(m.From)
		n.handleAppend(m)
	case MsgHeartbeat:
		n.followLeader(m.From)
		n.handleHeartbeat(m)
	case MsgVote:
		n.handleVote(m)
	case MsgPreVote:
		n.handlePreVote(m)
	case MsgVoteResp:
		if n.role == Candidate {
			n.tally(m, n.becomeLeader)
		}
	case MsgPreVoteResp:
		if n.role == PreCandidate {
			n.tally(m, n.becomeCandidate)
		}
	case MsgAppResp:
		if n.role == Leader {
			n.handleAppendResp(m)
		}
	case MsgHeartbeatResp:
		if n.role == Leader {
			n.handleHeartbeatResp(m)
		}
	}
}

// followLeader runs on every AppendEntries/heartbeat from the current term's leader.
func (n *Node) followLeader(leader string) {
	if n.role == Leader {
		// Two leaders in one term is impossible if the algorithm is correct.
		panic(fmt.Sprintf("raft %s: SAFETY VIOLATION: two leaders in term %d (%s and %s)", n.cfg.ID, n.hs.Term, n.cfg.ID, leader))
	}
	if n.role != Follower {
		n.becomeFollower(n.hs.Term, leader)
	}
	n.setLeader(leader)
	n.lastLeaderSeen = time.Now()
	n.resetElectionTimer()
}

func (n *Node) tally(m Message, win func()) {
	n.votes[m.From] = !m.Reject
	granted, rejected := 0, 0
	for _, v := range n.votes {
		if v {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= n.quorum:
		win()
	case rejected >= n.quorum:
		n.becomeFollower(n.hs.Term, "")
	}
}

func (n *Node) handleVote(m Message) {
	canVote := n.hs.Vote == m.From || (n.hs.Vote == "" && n.leader == "")
	grant := canVote && n.logUpToDate(m.Index, m.LogTerm)
	if grant {
		n.hs.Vote = m.From
		n.saveHardState() // durable BEFORE we answer
		n.resetElectionTimer()
	}
	n.tr.Send(Message{Type: MsgVoteResp, From: n.cfg.ID, To: m.From, Term: n.hs.Term, Reject: !grant})
}

func (n *Node) handlePreVote(m Message) {
	// m.Term is the term the pre-candidate WOULD use (its term + 1).
	grant := m.Term > n.hs.Term && !n.inLeaderLease() && n.logUpToDate(m.Index, m.LogTerm)
	// A grant echoes the asked-about term. A rejection carries our REAL term:
	// echoing the asked-about term would make the asker adopt it, which is
	// exactly the term inflation Pre-Vote exists to prevent.
	resp := Message{Type: MsgPreVoteResp, From: n.cfg.ID, To: m.From, Term: m.Term, Reject: !grant}
	if !grant {
		resp.Term = n.hs.Term
	}
	n.tr.Send(resp)
}

// ---------------------------------------------------------------- follower side

func (n *Node) handleAppend(m Message) {
	resp := Message{Type: MsgAppResp, From: n.cfg.ID, To: m.From, Term: n.hs.Term, Ctx: m.Ctx}

	if m.Index > n.lastIndex() {
		// We are missing entries before the ones sent; ask for our next index.
		resp.Reject, resp.Index, resp.Hint = true, m.Index, n.lastIndex()+1
		n.tr.Send(resp)
		return
	}
	if t := n.term(m.Index); t != m.LogTerm {
		// Log Matching check failed. Point the leader at the start of our
		// conflicting term so it can skip the whole term in one round trip.
		first := m.Index
		for first > n.commit+1 && n.term(first-1) == t {
			first--
		}
		resp.Reject, resp.Index, resp.Hint, resp.HintTerm = true, m.Index, first, t
		n.tr.Send(resp)
		return
	}

	// Prev entry matches. Skip entries we already have; truncate at the first conflict.
	es := m.Entries
	var trunc uint64
	for i, e := range es {
		if e.Index > n.lastIndex() {
			es = es[i:]
			break
		}
		if n.term(e.Index) != e.Term {
			trunc = e.Index
			es = es[i:]
			break
		}
		if i == len(es)-1 {
			es = nil // all already present
		}
	}
	if len(es) > 0 || trunc > 0 {
		n.appendLocal(trunc, es)
	}

	lastNew := m.Index + uint64(len(m.Entries))
	if c := min(m.Commit, lastNew); c > n.commit {
		n.commit = c
	}

	resp.Index = lastNew
	if n.disk.done.Load() >= n.diskSeq {
		n.tr.Send(resp)
	} else {
		// Acknowledge only after the entries are durable.
		n.pendingAcks = append(n.pendingAcks, pendingAck{seq: n.diskSeq, msg: resp})
	}
}

func (n *Node) handleHeartbeat(m Message) {
	// m.Commit is capped at what the leader knows we have, so our log matches up to it.
	if c := min(m.Commit, n.lastIndex()); c > n.commit {
		n.commit = c
	}
	n.tr.Send(Message{Type: MsgHeartbeatResp, From: n.cfg.ID, To: m.From, Term: n.hs.Term, Ctx: m.Ctx})
}

// ---------------------------------------------------------------- leader side

func (n *Node) handleProposals(first proposal) {
	ps := []proposal{first}
drain: // batching: take every proposal already waiting, append them together
	for len(ps) < 4096 {
		select {
		case p := <-n.propC:
			ps = append(ps, p)
		default:
			break drain
		}
	}
	if n.role != Leader {
		err := &NotLeaderError{Leader: n.leader}
		for _, p := range ps {
			p.resp <- proposeResult{err: err}
		}
		return
	}
	es := make([]Entry, len(ps))
	for i, p := range ps {
		es[i] = Entry{Index: n.lastIndex() + 1 + uint64(i), Term: n.hs.Term, Type: EntryNormal, Data: p.data}
	}
	n.appendLocal(0, es)
	for i, p := range ps {
		p.resp <- proposeResult{index: es[i].Index, term: es[i].Term}
	}
	// Send to followers now, in parallel with our own fsync (thesis §10.2.1).
	n.broadcastAppend()
}

func (n *Node) broadcastAppend() {
	for id := range n.progress {
		n.sendAppend(id)
	}
}

// sendAppend sends the next batch of entries to one follower, if its
// pipelining window allows.
func (n *Node) sendAppend(id string) {
	pr := n.progress[id]
	if pr.state == probe && pr.paused {
		return
	}
	if pr.state == replicate && (len(pr.inflight) >= n.cfg.MaxInflight || pr.next > n.lastIndex()) {
		return
	}
	prev := pr.next - 1
	end := min(n.lastIndex(), prev+uint64(n.cfg.MaxEntriesPerMsg))
	var es []Entry
	if end > prev {
		es = n.log[prev+1 : end+1]
	}
	n.tr.Send(Message{Type: MsgApp, From: n.cfg.ID, To: id, Term: n.hs.Term,
		Index: prev, LogTerm: n.term(prev), Entries: es, Commit: n.commit, Ctx: n.ctx})
	switch pr.state {
	case probe:
		pr.paused = true
	case replicate:
		if len(es) > 0 {
			pr.next = end + 1
			pr.inflight = append(pr.inflight, end)
		}
	}
}

func (n *Node) broadcastHeartbeat() {
	n.newRound()
	for id, pr := range n.progress {
		n.tr.Send(Message{Type: MsgHeartbeat, From: n.cfg.ID, To: id, Term: n.hs.Term,
			Commit: min(pr.match, n.commit), Ctx: n.ctx})
	}
	if n.quorum == 1 {
		// A one-node cluster is its own majority: nobody else can be elected,
		// so its lease renews every heartbeat without any acknowledgements.
		n.advanceLeaseAndReads()
	}
}

func (n *Node) newRound() {
	n.ctx++
	n.roundSent[n.ctx] = time.Now()
}

func (n *Node) handleAppendResp(m Message) {
	pr := n.progress[m.From]
	if pr == nil {
		return
	}
	n.noteAlive(pr, m.Ctx)

	if m.Reject {
		if m.Index <= pr.match || (pr.state == probe && m.Index != pr.next-1) {
			return // answer to an old message; ignore
		}
		next := m.Hint
		if m.HintTerm > 0 {
			// If we have entries of the follower's conflicting term, resume after
			// our last one; otherwise skip that whole term.
			for i := min(m.Index, n.lastIndex()); i > 0; i-- {
				if t := n.term(i); t == m.HintTerm {
					next = i + 1
					break
				} else if t < m.HintTerm {
					break
				}
			}
		}
		pr.next = max(pr.match+1, min(next, m.Index))
		pr.state, pr.paused, pr.inflight = probe, false, nil
		n.sendAppend(m.From)
		return
	}

	if m.Index > pr.match {
		pr.match = m.Index
		pr.lastProgress = time.Now()
		if pr.state == probe {
			pr.state, pr.paused, pr.inflight = replicate, false, nil
			pr.next = pr.match + 1
		} else {
			i := 0
			for ; i < len(pr.inflight) && pr.inflight[i] <= pr.match; i++ {
			}
			pr.inflight = pr.inflight[i:]
			if pr.next <= pr.match {
				pr.next = pr.match + 1
			}
		}
		n.maybeCommit()
	} else if pr.state == probe {
		pr.paused = false
	}
	// Keep the pipeline full.
	for pr.next <= n.lastIndex() && (pr.state == probe && !pr.paused || pr.state == replicate && len(pr.inflight) < n.cfg.MaxInflight) {
		before := pr.next
		n.sendAppend(m.From)
		if pr.next == before {
			break
		}
	}
}

func (n *Node) handleHeartbeatResp(m Message) {
	pr := n.progress[m.From]
	if pr == nil {
		return
	}
	n.noteAlive(pr, m.Ctx)
	if pr.match < n.lastIndex() {
		switch {
		case pr.state == probe:
			pr.paused = false
			n.sendAppend(m.From)
		case len(pr.inflight) > 0 && time.Since(pr.lastProgress) > 2*n.cfg.HeartbeatInterval:
			// Messages were probably lost. Fall back to probing from what we know matches.
			pr.state, pr.paused, pr.inflight = probe, false, nil
			pr.next = pr.match + 1
			n.sendAppend(m.From)
		default:
			n.sendAppend(m.From)
		}
	}
}

// noteAlive records that a follower answered a message from round ctx.
func (n *Node) noteAlive(pr *progress, ctx uint64) {
	pr.recentActive = true
	if ctx > pr.ackCtx {
		pr.ackCtx = ctx
		n.advanceLeaseAndReads()
	}
}

// quorumRound returns the highest round that a majority (including us) has
// acknowledged. We were certainly leader when that round was sent.
func (n *Node) quorumRound() uint64 {
	acks := []uint64{n.ctx} // we "acknowledge" our own latest round
	for _, pr := range n.progress {
		acks = append(acks, pr.ackCtx)
	}
	sort.Slice(acks, func(i, j int) bool { return acks[i] > acks[j] })
	return acks[n.quorum-1]
}

// advanceLeaseAndReads extends the lease and releases ReadIndex requests.
//
// Lease argument: round r was sent at time T. Every node in the majority that
// acknowledged r received it after T and, being "in lease", refuses to vote
// for anyone until at least ElectionTimeout after receiving it. Any new leader
// needs a vote from at least one of them, so none can exist before
// T + ElectionTimeout. We subtract LeaseMargin for clock-rate drift.
func (n *Node) advanceLeaseAndReads() {
	r := n.quorumRound()
	if sent, ok := n.roundSent[r]; ok && !n.cfg.DisableCheckQuorum {
		if until := sent.Add(n.cfg.ElectionTimeout - n.cfg.LeaseMargin); until.After(n.leaseUntil) {
			n.leaseUntil = until
		}
	}
	for k := range n.roundSent {
		if k < r {
			delete(n.roundSent, k)
		}
	}
	if len(n.readsInFlight) > 0 && r >= n.readRound {
		for _, rq := range n.readsInFlight {
			rq.resp <- readResult{index: n.readIndex}
		}
		n.readsInFlight = nil
		n.startReadRound()
	}
}

func (n *Node) handleRead(r readRequest) {
	if n.role != Leader {
		r.resp <- readResult{err: &NotLeaderError{Leader: n.leader}}
		return
	}
	n.readsWaiting = append(n.readsWaiting, r)
	if len(n.readsInFlight) == 0 {
		n.startReadRound()
	}
}

// startReadRound confirms leadership for every waiting read with one
// heartbeat round. Reads that arrive while a round is in flight wait for the
// next round, because the round they join must start after they arrived.
func (n *Node) startReadRound() {
	if len(n.readsWaiting) == 0 {
		return
	}
	if n.term(n.commit) != n.hs.Term {
		// Until our no-op commits we don't know the true commit index.
		// Retry on the next proposal/heartbeat cycle.
		return
	}
	n.readsInFlight, n.readsWaiting = n.readsWaiting, nil
	n.readIndex = n.commit
	n.broadcastHeartbeat()
	n.readRound = n.ctx
	if n.quorum == 1 {
		n.advanceLeaseAndReads()
	}
}

func (n *Node) failReads(err error) {
	for _, r := range append(n.readsWaiting, n.readsInFlight...) {
		r.resp <- readResult{err: err}
	}
	n.readsWaiting, n.readsInFlight = nil, nil
}

func (n *Node) failPending(err error) {
	n.failReads(err)
	for {
		select {
		case p := <-n.propC:
			p.resp <- proposeResult{err: err}
		case r := <-n.readC:
			r.resp <- readResult{err: err}
		default:
			return
		}
	}
}

// maybeCommit advances the commit index to the highest entry stored on a
// majority, counting only entries from the current term (Figure 8 rule).
func (n *Node) maybeCommit() {
	matches := []uint64{n.durableIdx}
	for _, pr := range n.progress {
		matches = append(matches, pr.match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	c := matches[n.quorum-1]
	if c > n.commit && n.term(c) == n.hs.Term {
		n.commit = c
		if n.cfg.OnCommit != nil {
			now := time.Now()
			i := 0
			for ; i < len(n.appendTimes) && n.appendTimes[i].index <= c; i++ {
				n.cfg.OnCommit(now.Sub(n.appendTimes[i].at))
			}
			n.appendTimes = n.appendTimes[i:]
		}
		// Followers learn the new commit index from the next append or heartbeat.
		if len(n.readsWaiting) > 0 && len(n.readsInFlight) == 0 {
			n.startReadRound()
		}
	}
}

// checkQuorum: a leader that has not heard from a majority for a whole
// election timeout steps down instead of believing it still leads.
func (n *Node) checkQuorum() {
	if n.cfg.DisableCheckQuorum {
		return
	}
	active := 1
	for _, pr := range n.progress {
		if pr.recentActive {
			active++
		}
		pr.recentActive = false
	}
	if active < n.quorum {
		n.cfg.Logf("%s: lost contact with a majority; stepping down", n.cfg.ID)
		n.becomeFollower(n.hs.Term, "")
	}
}
