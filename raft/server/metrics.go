package server

import (
	"net/http"
	"runtime"
	"strconv"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/metrics"
)

// CoreMetrics are timings measured inside the Raft core. Create them before
// the node and Install them into its config.
type CoreMetrics struct {
	// Fsync: duration of each WAL write+fsync. FsyncOps: disk operations it
	// covered (how well group commit is batching).
	Fsync, FsyncOps *metrics.Histogram
	// Commit: on the leader, time from appending entries to committing them
	// (its own fsync plus replication to a majority).
	Commit *metrics.Histogram
	// SnapshotSave: time to write a snapshot file (in the background).
	SnapshotSave *metrics.Histogram
	collectors   []metrics.Collector
}

// NewCoreMetrics creates the core histograms.
func NewCoreMetrics() *CoreMetrics {
	fv, f := metrics.NewHistogram("raft_fsync_seconds", "Duration of each WAL write and fsync.", metrics.LatencyBuckets)
	ov, o := metrics.NewHistogram("raft_fsync_batch_ops", "Disk operations covered by one fsync (group commit).", metrics.SizeBuckets)
	cv, c := metrics.NewHistogram("raft_commit_seconds", "Leader: time from appending entries to committing them (fsync + majority replication).", metrics.LatencyBuckets)
	sv, sn := metrics.NewHistogram("raft_snapshot_save_seconds", "Time to write a snapshot file to disk (background, not on the request path).", metrics.LatencyBuckets)
	return &CoreMetrics{Fsync: f, FsyncOps: o, Commit: c, SnapshotSave: sn, collectors: []metrics.Collector{fv, ov, cv, sv}}
}

// Install sets the core config's timing hooks.
func (m *CoreMetrics) Install(cfg *core.Config) {
	cfg.OnFsync = func(d time.Duration, ops int) {
		m.Fsync.ObserveDuration(d)
		m.FsyncOps.Observe(float64(ops))
	}
	cfg.OnCommit = func(d time.Duration) { m.Commit.ObserveDuration(d) }
	cfg.OnSnapshot = func(_ int, d time.Duration) { m.SnapshotSave.ObserveDuration(d) }
}

// registry builds the /metrics registry for this node.
func (s *Server) registry() *metrics.Registry {
	reg := metrics.NewRegistry()
	reg.Register(s.httpReqs, s.httpLat)
	reg.Register(s.rep.Metrics().Collectors()...)
	if s.Core != nil {
		reg.Register(s.Core.collectors...)
	}
	st := func() core.Status { return s.rep.Node().Status() }
	b2f := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	reg.Register(
		metrics.GaugeFunc("raft_term", "Current Raft term.", func() float64 { return float64(st().Term) }),
		metrics.GaugeFunc("raft_is_leader", "1 if this node is the leader.", func() float64 { return b2f(st().Role == core.Leader) }),
		metrics.GaugeFunc("raft_lease_valid", "1 if this node holds a valid leader lease.", func() float64 { return b2f(st().LeaseValid(time.Now())) }),
		metrics.GaugeFunc("raft_commit_index", "Highest committed log index known to this node.", func() float64 { return float64(st().Commit) }),
		metrics.GaugeFunc("raft_last_index", "Last index in this node's log.", func() float64 { return float64(st().LastIndex) }),
		metrics.GaugeFunc("raft_applied_index", "Last index applied to the booking state machine.", func() float64 { return float64(s.rep.FSM().Applied()) }),
		metrics.CounterFunc("raft_elections_total", "Elections this node started.", func() float64 { return float64(st().Elections) }),
		metrics.CounterFunc("raft_leader_changes_total", "Times this node saw a new leader.", func() float64 { return float64(st().LeaderChanges) }),
		metrics.GaugeFunc("raft_snapshot_index", "Last log index covered by this node's newest snapshot.", func() float64 { return float64(st().SnapshotIndex) }),
		metrics.CounterFunc("raft_snapshots_sent_total", "Leader: snapshots sent to followers that were too far behind.", func() float64 { return float64(st().SnapshotsSent) }),
		metrics.CounterFunc("raft_snapshots_installed_total", "Follower: snapshots installed from the leader.", func() float64 { return float64(st().SnapshotsInstalled) }),
		metrics.GaugeVecFunc("raft_follower_lag_entries", "Leader: entries each follower is behind.", "peer", func() map[string]float64 {
			ss := st()
			out := map[string]float64{}
			for id, m := range ss.FollowerMatch {
				out[id] = float64(ss.LastIndex - min(m, ss.LastIndex))
			}
			return out
		}),
		metrics.CounterFunc("raft_transport_dropped_total", "Raft messages dropped because a peer was slow or down.", func() float64 {
			if s.Drops == nil {
				return 0
			}
			return float64(s.Drops())
		}),
		metrics.CounterVecFunc("raft_store_fast_path_total", "Holds answered without consensus (reject) or from an idempotency record (replay).", "kind", func() map[string]float64 {
			bs := s.rep.Stats()
			return map[string]float64{"reject": float64(bs.FastRejects), "replay": float64(bs.FastReplays)}
		}),
		metrics.CounterFunc("raft_store_inflight_waits_total", "Requests that waited for a conflicting in-flight hold instead of logging a doomed one.", func() float64 { return float64(s.rep.Stats().Waits) }),
		metrics.CounterVecFunc("raft_store_reads_total", "ListOpen reads by kind (lease = no network, read_index = one heartbeat round).", "kind", func() map[string]float64 {
			bs := s.rep.Stats()
			return map[string]float64{"lease": float64(bs.LeaseReads), "read_index": float64(bs.ReadIndexReads)}
		}),
		metrics.CounterFunc("raft_store_shed_total", "Requests refused by admission control (answered busy, not applied).", func() float64 { return float64(s.rep.Stats().Shed) }),
		metrics.CounterFunc("raft_store_batches_total", "Log entries this node proposed while leader.", func() float64 { return float64(s.rep.Stats().Batches) }),
		metrics.GaugeFunc("go_goroutines", "Number of goroutines.", func() float64 { return float64(runtime.NumGoroutine()) }),
		metrics.GaugeFunc("go_memstats_heap_alloc_bytes", "Heap bytes in use.", func() float64 {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			return float64(ms.HeapAlloc)
		}),
	)
	if _, ok := processCPUSeconds(); ok { // not available on Windows
		reg.Register(metrics.CounterFunc("process_cpu_seconds_total", "User and system CPU time used by this process.", func() float64 {
			v, _ := processCPUSeconds()
			return v
		}))
	}
	return reg
}

// newHTTPMetrics uses the same names and labels as the booking service's
// deploy contract, so the team's Grafana panels work for Raft nodes too.
func newHTTPMetrics() (*metrics.CounterVec, *metrics.HistogramVec) {
	return metrics.NewCounterVec("http_requests_total", "HTTP requests by method, route pattern and status.", "method", "endpoint", "status"),
		metrics.NewHistogramVec("http_request_duration_seconds", "HTTP request latency by method and route pattern.", metrics.LatencyBuckets, "method", "endpoint")
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// instrument wraps a route's handler with request counting and timing.
// pattern is the route ("POST /v1/hold"), never the raw path.
func (s *Server) instrument(pattern string, h http.HandlerFunc) http.HandlerFunc {
	method, _, _ := cutSpace(pattern)
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		h(sw, r)
		s.httpReqs.With(method, pattern, strconv.Itoa(sw.status)).Inc()
		s.httpLat.With(method, pattern).ObserveDuration(time.Since(start))
	}
}

func cutSpace(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}
