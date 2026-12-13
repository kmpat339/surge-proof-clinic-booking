// Package replica ties one Raft node (raft/core) to the booking state machine
// (raft/booking). A Replica is one server of the Raft slot store.
//
// On the leader, a request goes through three goroutines:
//
//		caller --Submit--> batcher --Propose--> Raft log ... commit
//		                                                       |
//		caller <--result-- applier <--Applied()----------------+
//
//	  - batcher: packs waiting requests into ONE log entry with ONE leader
//	    timestamp. At most MaxInflightBatches entries are in flight; while they
//	    commit, new requests queue up and go into the next, bigger batch. So
//	    batches grow on their own under load (like group commit) and add no
//	    waiting when load is light.
//	  - applier: applies every committed entry to the state machine, on every
//	    node, and hands each result to the caller that is waiting for it.
//	    Every SnapshotEntries entries it also encodes the state machine and
//	    hands it to Raft as a snapshot, so the log before it can be deleted.
//	  - watcher: if this node stops being leader, fails waiting requests with a
//	    retryable error. Their entries may or may not commit later; the caller
//	    retries with the same idempotency key and gets the real outcome.
//
// Fast path (fastpath.go): before a Hold enters the log, the leader checks
// whether committed state already decides it (a retry of a committed request,
// a booked or held slot, an empty dose pool). Those answers need no consensus.
// In a rush where thousands of patients want one slot, only the winner's hold
// is written to the log; DynamoDB, by contrast, pays a full replicated write
// attempt for every loser.
package replica

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/metrics"
)

var (
	// ErrLeadershipLost means the request was proposed but this node stopped
	// being leader before the result was known. It may or may not have taken
	// effect; retry with the same idempotency key to find out.
	ErrLeadershipLost = errors.New("replica: leadership lost before commit; retry with the same idempotency key")
	// ErrStopped is returned after Stop.
	ErrStopped = errors.New("replica: stopped")
	// ErrBusy means the leader is shedding load: the request was NOT applied
	// (it never entered the log), so retrying later is always safe.
	ErrBusy = errors.New("replica: overloaded, request not applied; retry later")
)

// IsRetryable reports whether a client should retry err on the current leader
// (with the same idempotency key). Every "the server went away before
// answering" case is retryable: the command may or may not have committed,
// and only a retry with the same key can find out safely.
func IsRetryable(err error) bool {
	return core.IsNotLeader(err) || errors.Is(err, ErrLeadershipLost) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, core.ErrStopped) ||
		errors.Is(err, ErrStopped)
}

// Config tunes batching. Zero values get defaults.
type Config struct {
	// MaxBatch caps how many commands go into one log entry.
	MaxBatch int
	// MaxInflightBatches caps how many entries this leader has proposed but not
	// yet applied. Smaller = bigger batches and fewer entries; larger = lower
	// latency at light load.
	MaxInflightBatches int
	// Clock is the leader's clock for timestamps (tests may fake it).
	Clock func() time.Time
	// DisableFastPath sends every request through the log. E6 runs with it on
	// and off to measure how much of the result comes from the fast path.
	DisableFastPath bool
	// SnapshotEntries and SnapshotBytes: take a snapshot (and let Raft delete
	// the log before it) after this many applied log entries or this many
	// bytes of applied log data, whichever comes first. Encoding pauses the
	// applier (about 0.1 s for 200k slots), so they should be large. A
	// negative SnapshotEntries turns snapshots off.
	SnapshotEntries int
	SnapshotBytes   int64
	// MaxPending caps the requests this leader is working on at once
	// (queued, waiting on a conflicting hold, or in the log). Beyond it, new
	// requests get ErrBusy at once instead of joining an ever-longer queue:
	// in a surge, a quick "try again" beats a timeout after a long wait.
	// Default 10000 (about a quarter second of queue at full speed, enough to
	// ride out a snapshot pause); negative = no limit.
	MaxPending int
	// MaxWaitersPerKey caps requests waiting on one slot's in-flight hold
	// (the hottest slot in a surge); the rest get ErrBusy. Default 10000;
	// negative = no limit.
	MaxWaitersPerKey int
}

func (c Config) withDefaults() Config {
	if c.MaxBatch == 0 {
		c.MaxBatch = 2048
	}
	if c.MaxInflightBatches == 0 {
		c.MaxInflightBatches = 8
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 50000
	}
	if c.SnapshotBytes == 0 {
		c.SnapshotBytes = 128 << 20
	}
	if c.MaxPending == 0 {
		c.MaxPending = 10000
	}
	if c.MaxWaitersPerKey == 0 {
		c.MaxWaitersPerKey = 10000
	}
	return c
}

type result struct {
	res booking.Result
	err error
}

type request struct {
	cmd      booking.Command
	resC     chan result // buffered(1): the applier/watcher never blocks on a caller
	enqueued time.Time
}

// batch is one proposed log entry this leader is waiting on.
type batch struct {
	index, term uint64
	ids         []uint64
	proposed    time.Time
}

// BatchStats are counters for metrics and the E6 report.
type BatchStats struct {
	Batches, Commands uint64 // proposed by this node while leader
	FastRejects       uint64 // holds rejected from committed state, no log entry
	FastReplays       uint64 // retries answered from a committed idempotency record
	Waits             uint64 // times a request waited for a conflicting in-flight hold
	LeaseReads        uint64 // ListOpen answered under the lease (no network)
	ReadIndexReads    uint64 // ListOpen that needed a heartbeat round first
	Snapshots         uint64 // snapshots this node took and handed to Raft
	Shed              uint64 // requests answered ErrBusy (admission control)
}

// Replica is one server of the Raft slot store.
type Replica struct {
	node *core.Node
	fsm  *booking.FSM
	cfg  Config

	reqC  chan *request
	slots chan struct{} // semaphore: one token per in-flight batch

	mu       sync.Mutex
	waiters  map[uint64]*request // ReqID -> caller waiting for its result
	pending  []batch             // proposed, not yet applied, in index order
	applied  uint64
	inflight map[string]*inflight // fast path: holds in the log but not applied yet
	reqKeys  map[uint64][]string  // ReqID -> its inflight keys

	idPrefix uint64
	idSeq    atomic.Uint64

	batches, commands               atomic.Uint64
	fastRejects, fastReplays, waits atomic.Uint64
	leaseReads, readIndexReads      atomic.Uint64
	snapshots                       atomic.Uint64
	shed                            atomic.Uint64
	active                          atomic.Int64   // requests in Submit right now
	waiting                         map[string]int // key -> requests waiting on its in-flight hold (under mu)
	applyErr                        atomic.Pointer[error]

	// applier only: log applied since the last snapshot
	sinceSnapEntries int
	sinceSnapBytes   int64

	m *Metrics

	stopC chan struct{}
	wg    sync.WaitGroup
}

// Metrics are the replica's Prometheus metrics (register Collectors()).
type Metrics struct {
	// Request: time from Submit to answer, by op and path ("fast" = answered
	// from committed state, "log" = went through consensus).
	Request *metrics.HistogramVec
	// Queue: time a request waited before its batch was proposed.
	Queue *metrics.Histogram
	// Consensus: time from proposing a batch to applying it (commit + apply).
	Consensus *metrics.Histogram
	// BatchSize: commands per proposed log entry.
	BatchSize *metrics.Histogram
	// Outcomes: answers by op and outcome.
	Outcomes *metrics.CounterVec
	// Snapshot: time to encode the state machine for a snapshot (the applier
	// is paused for this long). SnapshotSize: bytes of the last snapshot.
	Snapshot     *metrics.Histogram
	SnapshotSize *metrics.Histogram

	collectors []metrics.Collector
}

func newMetrics() *Metrics {
	m := &Metrics{
		Request:  metrics.NewHistogramVec("raft_store_request_seconds", "Time from request to answer in the Raft store, by op and path (fast = no consensus, log = through the Raft log).", metrics.LatencyBuckets, "op", "path"),
		Outcomes: metrics.NewCounterVec("raft_store_operations_total", "Store answers by op and outcome.", "op", "outcome"),
	}
	qv, q := metrics.NewHistogram("raft_store_queue_seconds", "Time a request waited for its batch to be proposed.", metrics.LatencyBuckets)
	cv, c := metrics.NewHistogram("raft_store_consensus_seconds", "Time from proposing a batch to applying it (replication, fsync, commit, apply).", metrics.LatencyBuckets)
	bv, b := metrics.NewHistogram("raft_store_batch_commands", "Commands per proposed log entry.", metrics.SizeBuckets)
	sv, sn := metrics.NewHistogram("raft_store_snapshot_encode_seconds", "Time to encode the state machine for a snapshot (the applier pauses meanwhile).", metrics.LatencyBuckets)
	zv, sz := metrics.NewHistogram("raft_store_snapshot_bytes", "Size of each snapshot taken.", []float64{1 << 16, 1 << 20, 4 << 20, 16 << 20, 64 << 20, 256 << 20, 1 << 30})
	m.Queue, m.Consensus, m.BatchSize, m.Snapshot, m.SnapshotSize = q, c, b, sn, sz
	m.collectors = []metrics.Collector{m.Request, m.Outcomes, qv, cv, bv, sv, zv}
	return m
}

// Collectors returns the replica's metrics for registration.
func (m *Metrics) Collectors() []metrics.Collector { return m.collectors }

// Metrics returns the replica's metrics.
func (r *Replica) Metrics() *Metrics { return r.m }

var opNames = map[booking.CmdType]string{
	booking.CmdHold: "hold", booking.CmdConfirm: "confirm", booking.CmdRelease: "release",
	booking.CmdSeedSlot: "seed", booking.CmdSeedPool: "seed", booking.CmdSetPolicy: "policy",
}

var codeNames = map[booking.Code]string{
	booking.OK: "ok", booking.CodeNotFound: "not_found", booking.CodeSlotTaken: "slot_taken",
	booking.CodeHoldExpired: "hold_expired", booking.CodePatientHasHold: "patient_has_hold",
	booking.CodeBadRequest: "bad_request",
}

func (r *Replica) observe(op booking.CmdType, path string, start time.Time, res booking.Result, replay bool, err error) {
	name := opNames[op]
	r.m.Request.With(name, path).ObserveDuration(time.Since(start))
	outcome := codeNames[res.Code]
	switch {
	case err != nil && core.IsNotLeader(err):
		outcome = "not_leader"
	case errors.Is(err, ErrBusy):
		outcome = "busy"
	case err != nil && IsRetryable(err):
		outcome = "unknown"
	case err != nil:
		outcome = "error"
	case replay:
		outcome = "duplicate"
	}
	r.m.Outcomes.With(name, outcome).Inc()
}

// New starts a replica on top of a running node. The replica owns the node's
// Applied() stream: nothing else may read it.
func New(node *core.Node, fsm *booking.FSM, cfg Config) *Replica {
	cfg = cfg.withDefaults()
	r := &Replica{
		node:     node,
		fsm:      fsm,
		cfg:      cfg,
		reqC:     make(chan *request, 65536),
		slots:    make(chan struct{}, cfg.MaxInflightBatches),
		waiters:  make(map[uint64]*request),
		inflight: make(map[string]*inflight),
		reqKeys:  make(map[uint64][]string),
		waiting:  make(map[string]int),
		// Request IDs must be unique across every leader that ever proposes,
		// so the top 24 bits are random per process.
		idPrefix: uint64(rand.New(rand.NewSource(time.Now().UnixNano())).Int63n(1<<24)) << 40,
		m:        newMetrics(),
		stopC:    make(chan struct{}),
	}
	r.wg.Add(3)
	go r.batcher()
	go r.applier()
	go r.watcher()
	return r
}

// Node returns the underlying Raft node.
func (r *Replica) Node() *core.Node { return r.node }

// FSM returns the state machine (read-only use).
func (r *Replica) FSM() *booking.FSM { return r.fsm }

// Stats returns batching counters.
func (r *Replica) Stats() BatchStats {
	return BatchStats{Batches: r.batches.Load(), Commands: r.commands.Load(),
		FastRejects: r.fastRejects.Load(), FastReplays: r.fastReplays.Load(), Waits: r.waits.Load(),
		LeaseReads: r.leaseReads.Load(), ReadIndexReads: r.readIndexReads.Load(), Snapshots: r.snapshots.Load(),
		Shed: r.shed.Load()}
}

// Stop stops the replica's goroutines (not the node).
func (r *Replica) Stop() {
	select {
	case <-r.stopC:
	default:
		close(r.stopC)
	}
	r.wg.Wait()
	r.failAll(ErrStopped)
}

// Submit runs one command through consensus and returns its result. Only the
// leader accepts commands; other nodes return a core.NotLeaderError naming
// the leader they know of.
func (r *Replica) Submit(ctx context.Context, cmd booking.Command) (res booking.Result, err error) {
	start, path, replay := time.Now(), "log", false
	defer func() { r.observe(cmd.Type, path, start, res, replay, err) }()
	if s := r.node.Status(); s.Role != core.Leader {
		return booking.Result{}, &core.NotLeaderError{Leader: s.Leader}
	}
	// Admission control: shed new work once the leader is saturated.
	if n := r.active.Add(1); r.cfg.MaxPending > 0 && n > int64(r.cfg.MaxPending) {
		r.active.Add(-1)
		r.shed.Add(1)
		return booking.Result{}, ErrBusy
	}
	defer r.active.Add(-1)
	cmd.ReqID = r.idPrefix | (r.idSeq.Add(1) & (1<<40 - 1))
	var keys []string
	if cmd.Type == booking.CmdHold && !r.cfg.DisableFastPath {
		for {
			fres, decided, isReplay, wait, ks := r.fastPath(cmd)
			if decided {
				path, replay = "fast", isReplay
				return fres, nil
			}
			if wait == nil {
				keys = ks
				break
			}
			// A conflicting hold is in flight: wait for it, then decide again.
			// ks names the key we wait on; too many waiters there = shed.
			r.mu.Lock()
			if r.cfg.MaxWaitersPerKey > 0 && r.waiting[ks[0]] >= r.cfg.MaxWaitersPerKey {
				r.mu.Unlock()
				r.shed.Add(1)
				return booking.Result{}, ErrBusy
			}
			r.waiting[ks[0]]++
			r.mu.Unlock()
			r.waits.Add(1)
			var werr error
			select {
			case <-wait:
			case <-ctx.Done():
				werr = ctx.Err()
			case <-r.stopC:
				werr = ErrStopped
			}
			r.mu.Lock()
			if r.waiting[ks[0]]--; r.waiting[ks[0]] <= 0 {
				delete(r.waiting, ks[0])
			}
			r.mu.Unlock()
			if werr != nil {
				return booking.Result{}, werr
			}
		}
	}
	req := &request{cmd: cmd, resC: make(chan result, 1), enqueued: time.Now()}
	r.mu.Lock()
	r.waiters[cmd.ReqID] = req
	if len(keys) > 0 {
		r.reqKeys[cmd.ReqID] = keys
	}
	r.mu.Unlock()

	select {
	case r.reqC <- req:
	case <-ctx.Done():
		r.forgetUnsent(cmd.ReqID)
		return booking.Result{}, ctx.Err()
	case <-r.stopC:
		r.forgetUnsent(cmd.ReqID)
		return booking.Result{}, ErrStopped
	}
	select {
	case out := <-req.resC:
		return out.res, out.err
	case <-ctx.Done():
		// The command may still commit; a retry with the same key will see it.
		r.forget(cmd.ReqID)
		return booking.Result{}, ctx.Err()
	}
}

// forget stops waiting for a request that is already in the pipeline. Its
// inflight keys stay registered until its batch finishes.
func (r *Replica) forget(id uint64) {
	r.mu.Lock()
	delete(r.waiters, id)
	r.mu.Unlock()
}

// forgetUnsent drops a request that never reached the batcher.
func (r *Replica) forgetUnsent(id uint64) {
	r.mu.Lock()
	delete(r.waiters, id)
	r.releaseKeysLocked(id)
	r.mu.Unlock()
}

// resolveLocked hands a result to the caller (if still waiting) and releases
// the request's inflight keys. Caller holds r.mu.
func (r *Replica) resolveLocked(id uint64, res result) {
	if w, ok := r.waiters[id]; ok {
		delete(r.waiters, id)
		w.resC <- res
	}
	r.releaseKeysLocked(id)
}

// ---------------------------------------------------------------- batcher

func (r *Replica) batcher() {
	defer r.wg.Done()
	var lastStamp time.Time
	for {
		// Wait for room in the pipeline FIRST, then take everything queued:
		// while all slots are busy, requests pile up and form a bigger batch.
		select {
		case r.slots <- struct{}{}:
		case <-r.stopC:
			return
		}
		var first *request
		select {
		case first = <-r.reqC:
		case <-r.stopC:
			return
		}
		reqs := []*request{first}
	drain:
		for len(reqs) < r.cfg.MaxBatch {
			select {
			case q := <-r.reqC:
				reqs = append(reqs, q)
			default:
				break drain
			}
		}

		// One timestamp for the whole entry, never behind an earlier one
		// (a new leader's clock may be behind the old leader's).
		stamp := r.cfg.Clock().UTC()
		if fnow := r.fsm.Now(); stamp.Before(fnow) {
			stamp = fnow
		}
		if stamp.Before(lastStamp) {
			stamp = lastStamp
		}
		lastStamp = stamp

		b := booking.Batch{Stamp: stamp, Cmds: make([]booking.Command, len(reqs))}
		ids := make([]uint64, len(reqs))
		proposed := time.Now()
		for i, q := range reqs {
			b.Cmds[i] = q.cmd
			ids[i] = q.cmd.ReqID
			r.m.Queue.ObserveDuration(proposed.Sub(q.enqueued))
		}
		r.m.BatchSize.Observe(float64(len(reqs)))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		index, term, err := r.node.Propose(ctx, booking.EncodeBatch(b))
		cancel()

		r.mu.Lock()
		if err != nil {
			for _, id := range ids {
				r.resolveLocked(id, result{err: err})
			}
			r.mu.Unlock()
			<-r.slots
			continue
		}
		r.batches.Add(1)
		r.commands.Add(uint64(len(ids)))
		bt := batch{index: index, term: term, ids: ids, proposed: proposed}
		if index <= r.applied {
			// Already applied before we got here; results were delivered.
			r.finishLocked(bt)
		} else {
			r.pending = append(r.pending, bt)
		}
		r.mu.Unlock()
	}
}

// finishLocked releases a batch's pipeline slot and fails any of its callers
// that did not get a result: their entry was replaced by another leader's.
func (r *Replica) finishLocked(b batch) {
	for _, id := range b.ids {
		r.resolveLocked(id, result{err: ErrLeadershipLost})
	}
	select {
	case <-r.slots:
	default:
	}
}

// ---------------------------------------------------------------- applier

func (r *Replica) applier() {
	defer r.wg.Done()
	for {
		var entries []core.Entry
		select {
		case entries = <-r.node.Applied():
		case <-r.node.Done():
			return
		case <-r.stopC:
			return
		}
		for _, e := range entries {
			outs, err := r.fsm.Apply(e)
			if err != nil {
				r.applyErr.Store(&err)
			}
			if e.Type == core.EntrySnapshot {
				r.sinceSnapEntries, r.sinceSnapBytes = 0, 0
			} else {
				r.sinceSnapEntries++
				r.sinceSnapBytes += int64(len(e.Data))
			}
			r.mu.Lock()
			for _, o := range outs {
				r.resolveLocked(o.ReqID, result{res: o.Result})
			}
			r.applied = e.Index
			for len(r.pending) > 0 && r.pending[0].index <= e.Index {
				r.m.Consensus.ObserveDuration(time.Since(r.pending[0].proposed))
				r.finishLocked(r.pending[0])
				r.pending = r.pending[1:]
			}
			r.mu.Unlock()
		}
		r.maybeSnapshot()
	}
}

// maybeSnapshot hands Raft a snapshot once enough log has been applied since
// the last one. It runs on the applier, between entries, so the encoded state
// is exactly the state after FSM.Applied().
func (r *Replica) maybeSnapshot() {
	if r.cfg.SnapshotEntries < 0 ||
		(r.sinceSnapEntries < r.cfg.SnapshotEntries && r.sinceSnapBytes < r.cfg.SnapshotBytes) {
		return
	}
	start := time.Now()
	idx, data := r.fsm.Snapshot()
	r.m.Snapshot.ObserveDuration(time.Since(start))
	if err := r.node.Compact(idx, data); err != nil {
		return // busy or stopping; try again after the next entries
	}
	r.m.SnapshotSize.Observe(float64(len(data)))
	r.snapshots.Add(1)
	r.sinceSnapEntries, r.sinceSnapBytes = 0, 0
}

// ApplyError returns the first error the state machine reported (nil if none).
func (r *Replica) ApplyError() error {
	if p := r.applyErr.Load(); p != nil {
		return *p
	}
	return nil
}

// ---------------------------------------------------------------- watcher

// watcher fails in-flight requests when this node is no longer the leader of
// the term in which they were proposed.
func (r *Replica) watcher() {
	defer r.wg.Done()
	tk := time.NewTicker(5 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
		case <-r.stopC:
			return
		}
		s := r.node.Status()
		r.mu.Lock()
		kept := r.pending[:0]
		for _, b := range r.pending {
			if s.Role == core.Leader && s.Term == b.term {
				kept = append(kept, b)
			} else {
				r.finishLocked(b)
			}
		}
		r.pending = kept
		r.mu.Unlock()
	}
}

func (r *Replica) failAll(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id := range r.waiters {
		r.resolveLocked(id, result{err: err})
	}
	for id := range r.reqKeys {
		r.releaseKeysLocked(id)
	}
	r.pending = nil
}
