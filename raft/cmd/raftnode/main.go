// Command raftnode runs one server of the Raft slot store: a Raft node
// (raft/core), the booking state machine (raft/booking), the batcher and fast
// path (raft/replica), and the client HTTP API (raft/server).
//
// Every flag can also be set with the environment variable in brackets, so the
// same binary runs from a shell, Docker, or an EC2 user-data script.
//
// A 3-node cluster on one machine:
//
//	raftnode -id n1 -data d1 -raft-listen :7101 -api-listen :7001 \
//	  -raft-peers n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103 \
//	  -api-peers  n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
//	(and the same for n2 and n3 with their own -id, -data and ports)
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	rclient "github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/escrow"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/replica"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/server"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("raftnode stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var (
		id          = flag.String("id", env("RAFT_ID", ""), "this node's ID [RAFT_ID]")
		raftPeers   = flag.String("raft-peers", env("RAFT_PEERS", ""), "id=host:port for every node's Raft port, comma-separated [RAFT_PEERS]")
		apiPeers    = flag.String("api-peers", env("API_PEERS", ""), "id=host:port for every node's client API, comma-separated [API_PEERS]")
		raftListen  = flag.String("raft-listen", env("RAFT_LISTEN", ":7100"), "address for Raft traffic [RAFT_LISTEN]")
		apiListen   = flag.String("api-listen", env("API_LISTEN", ":7000"), "address for the client API [API_LISTEN]")
		binListen   = flag.String("bin-listen", env("BIN_LISTEN", ""), "address for the binary client protocol (default: API port + 200, e.g. :7200); \"off\" = none [BIN_LISTEN]")
		binAdv      = flag.String("bin-advertise", env("BIN_ADVERTISE", ""), "binary address clients should dial (default: this node's API host + the bin-listen port) [BIN_ADVERTISE]")
		dataDir     = flag.String("data", env("DATA_DIR", "./raft-data"), "directory for the write-ahead log [DATA_DIR]")
		fsync       = flag.Bool("fsync", envBool("FSYNC", true), "fsync the WAL; never turn off in a real run [FSYNC]")
		heartbeat   = flag.Duration("heartbeat", envDur("HEARTBEAT", 50*time.Millisecond), "leader heartbeat interval [HEARTBEAT]")
		election    = flag.Duration("election-timeout", envDur("ELECTION_TIMEOUT", 500*time.Millisecond), "minimum election timeout; a crashed leader is replaced after 1-2x this [ELECTION_TIMEOUT]")
		groups      = flag.Int("groups", envInt("GROUPS", 1), "Raft groups (Multi-Raft): clinics are split over them and their leaders spread over the nodes [GROUPS]")
		preferred   = flag.String("preferred-leader", env("PREFERRED_LEADER", ""), "node that should lead when healthy, e.g. the one next to most clients [PREFERRED_LEADER]")
		fastPath    = flag.Bool("fast-path", envBool("FAST_PATH", true), "answer losing holds and retries without consensus [FAST_PATH]")
		maxPending  = flag.Int("max-pending", envInt("MAX_PENDING", 0), "admission control: max requests in progress on the leader before answering busy (0 = default 10000, -1 = no limit) [MAX_PENDING]")
		maxBatch    = flag.Int("max-batch", envInt("MAX_BATCH", 0), "max commands per log entry (0 = default) [MAX_BATCH]")
		inflight    = flag.Int("max-inflight-batches", envInt("MAX_INFLIGHT_BATCHES", 0), "max proposed-but-unapplied entries (0 = default) [MAX_INFLIGHT_BATCHES]")
		preVote     = flag.Bool("prevote", envBool("PREVOTE", true), "Pre-Vote elections [PREVOTE]")
		quorum      = flag.Bool("check-quorum", envBool("CHECK_QUORUM", true), "CheckQuorum and leader leases [CHECK_QUORUM]")
		admin       = flag.Bool("admin", envBool("ADMIN_ENDPOINTS", false), "enable /admin fault-injection endpoints; experiments only [ADMIN_ENDPOINTS]")
		escrowEvery = flag.Duration("escrow-interval", envDur("ESCROW_INTERVAL", 0), "Multi-Raft: how often the escrow rebalancer looks for empty shares (0 = default) [ESCROW_INTERVAL]")
		snapEvery   = flag.Int("snapshot-entries", envInt("SNAPSHOT_ENTRIES", 0), "snapshot after this many log entries (0 = default 50000, -1 = never) [SNAPSHOT_ENTRIES]")
		snapMB      = flag.Int("snapshot-mb", envInt("SNAPSHOT_MB", 0), "snapshot after this many MB of log (0 = default 128) [SNAPSHOT_MB]")
		segmentMB   = flag.Int("wal-segment-mb", envInt("WAL_SEGMENT_MB", 0), "WAL segment file size in MB (0 = default 64) [WAL_SEGMENT_MB]")
		prealloc    = flag.Bool("wal-prealloc", envBool("WAL_PREALLOC", true), "preallocate WAL segments so fdatasync skips metadata (Linux) [WAL_PREALLOC]")
	)
	flag.Parse()

	if *id == "" {
		return errors.New("-id is required")
	}
	rp, err := wire.ParsePeers(*raftPeers)
	if err != nil {
		return fmt.Errorf("-raft-peers: %w", err)
	}
	ap, err := wire.ParsePeers(*apiPeers)
	if err != nil {
		return fmt.Errorf("-api-peers: %w", err)
	}
	if _, ok := rp[*id]; !ok {
		return fmt.Errorf("-raft-peers does not include this node %q", *id)
	}
	for pid := range rp {
		if _, ok := ap[pid]; !ok {
			return fmt.Errorf("-api-peers is missing node %q", pid)
		}
	}

	tr, err := core.NewTCPTransport(*id, *raftListen, rp)
	if err != nil {
		return fmt.Errorf("raft listener: %w", err)
	}
	defer tr.Close()

	// Multi-Raft: n independent groups over one transport. Group g's data is
	// in DATA_DIR/g<g>, and (unless PREFERRED_LEADER pins every group to one
	// node) its preferred leader is the g-th node, so the leaders - and the
	// write load - spread over the machines.
	n := max(*groups, 1)
	trs := []core.Transport{tr}
	if n > 1 {
		trs = core.Mux(tr, n)
	}
	peerIDs := wire.PeerIDs(rp)
	coreMetrics := server.NewCoreMetrics()
	var nodes []*core.Node
	var reps []*replica.Replica
	for g := 0; g < n; g++ {
		dir, pref := *dataDir, *preferred
		if n > 1 {
			dir = filepath.Join(*dataDir, fmt.Sprintf("g%d", g))
			if pref == "" {
				pref = peerIDs[g%len(peerIDs)]
			}
		}
		group := g
		ncfg := core.Config{
			ID: *id, Peers: peerIDs, DataDir: dir, Fsync: *fsync,
			HeartbeatInterval: *heartbeat, ElectionTimeout: *election,
			DisablePreVote: !*preVote, DisableCheckQuorum: !*quorum,
			SegmentBytes: int64(*segmentMB) << 20, PreferredLeader: pref, DisablePreallocate: !*prealloc,
			Logf: func(format string, args ...any) {
				log.Info(fmt.Sprintf(format, args...), "event", "raft", "group", group)
			},
		}
		if g == 0 {
			coreMetrics.Install(&ncfg) // core timings are reported for group 0
		}
		node, err := core.NewNode(ncfg, trs[g])
		if err != nil {
			return fmt.Errorf("start node (group %d): %w", g, err)
		}
		nodes = append(nodes, node)
		reps = append(reps, replica.New(node, booking.NewFSM(), replica.Config{
			MaxBatch: *maxBatch, MaxInflightBatches: *inflight, DisableFastPath: !*fastPath, MaxPending: *maxPending,
			SnapshotEntries: *snapEvery, SnapshotBytes: int64(*snapMB) << 20,
			Clock: func() time.Time { return time.Now().Add(time.Duration(clockOffset.Load())) },
		}))
	}
	node := nodes[0]

	srv := server.NewGroups(reps, ap)
	srv.Drops = tr.Dropped.Load
	srv.Core = coreMetrics
	if *admin {
		srv.Admin = &nodeAdmin{tr: tr, node: node, nodes: nodes, log: log}
		log.Warn("admin fault-injection endpoints are ON (experiments only)")
	}
	if *binListen == "" {
		*binListen = defaultBinListen(*apiListen)
	}
	if *binListen != "off" {
		bln, err := net.Listen("tcp", *binListen)
		if err != nil {
			return fmt.Errorf("binary listener: %w", err)
		}
		defer bln.Close()
		srv.BinAddr = advertise(*binAdv, bln.Addr().String(), ap[*id])
		go srv.ServeBinary(bln)
	}
	if n > 1 {
		// Escrowed dose pools: the node leading group 0 moves doses between
		// the groups' shares (raft/escrow).
		var apis []string
		for _, pid := range peerIDs {
			apis = append(apis, ap[pid])
		}
		cl, err := rclient.New(rclient.Config{Nodes: apis})
		if err != nil {
			return err
		}
		rb := &escrow.Rebalancer{Client: cl, View: func() []wire.EscrowGroup { return server.EscrowView(reps) },
			Active: func() bool { return nodes[0].Status().Role == core.Leader }, Interval: *escrowEvery}
		rctx, rcancel := context.WithCancel(context.Background())
		defer rcancel()
		go rb.Run(rctx)
	}
	httpSrv := &http.Server{Addr: *apiListen, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	httpErr := make(chan error, 1)
	go func() { httpErr <- httpSrv.ListenAndServe() }()

	log.Info("raftnode started", "id", *id, "raft", *raftListen, "api", *apiListen, "data", *dataDir,
		"fsync", *fsync, "fast_path", *fastPath, "election_timeout", election.String(), "peers", wire.PeerIDs(rp))

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	var stopErr error
	select {
	case s := <-sig:
		log.Info("shutting down", "signal", s.String())
	case err := <-httpErr:
		stopErr = fmt.Errorf("client API: %w", err)
	case err := <-firstDone(nodes):
		stopErr = fmt.Errorf("raft node stopped: %v", err) // e.g. the disk failed
	}

	// A leader that is shutting down on purpose hands leadership over first
	// (in every group it leads), so the cluster keeps taking writes instead of
	// waiting out an election timeout (a crash, by definition, cannot do this).
	if stopErr == nil {
		for g, nd := range nodes {
			if nd.Status().Role == core.Leader {
				tctx, tcancel := context.WithTimeout(context.Background(), 2**election)
				err := nd.TransferLeadership(tctx, "")
				tcancel()
				log.Info("leadership transfer before shutdown", "group", g, "err", err)
			}
		}
	}

	// Stop taking requests, let in-flight ones finish, then stop Raft.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	httpSrv.Shutdown(ctx)
	for g, nd := range nodes {
		nd.Stop()
		reps[g].Stop()
		if err := nd.Err(); err != nil && stopErr == nil {
			stopErr = err
		}
	}
	return stopErr
}

// firstDone delivers the error of the first group's node that stops.
func firstDone(nodes []*core.Node) <-chan error {
	out := make(chan error, len(nodes))
	for _, nd := range nodes {
		go func(nd *core.Node) {
			<-nd.Done()
			out <- nd.Err()
		}(nd)
	}
	return out
}

// defaultBinListen is the API listen address with the port raised by 200
// (":7000" -> ":7200", "127.0.0.1:7001" -> "127.0.0.1:7201"), so several
// nodes on one machine get distinct ports without extra flags.
func defaultBinListen(apiListen string) string {
	host, port, err := net.SplitHostPort(apiListen)
	if err != nil {
		return "off"
	}
	p, err := strconv.Atoi(port)
	if err != nil || p == 0 {
		return "off"
	}
	return net.JoinHostPort(host, strconv.Itoa(p+200))
}

// advertise picks the binary address to publish: the explicit one if given;
// otherwise the listener's port on this node's API host (from -api-peers), so
// ":7200" becomes "10.0.1.10:7200".
func advertise(explicit, listen, apiAddr string) string {
	if explicit != "" {
		return explicit
	}
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		if h, _, err := net.SplitHostPort(apiAddr); err == nil && h != "" {
			host = h
		}
	}
	return net.JoinHostPort(host, port)
}

// clockOffset shifts the wall clock this node stamps hold times with
// (experiments: /admin/fault clock_offset).
var clockOffset atomic.Int64

// nodeAdmin implements fault injection for experiments.
type nodeAdmin struct {
	tr    *core.TCPTransport
	node  *core.Node   // group 0
	nodes []*core.Node // every group
	log   *slog.Logger

	mu       sync.Mutex
	stopBurn chan struct{}
}

// Fault replaces this node's gray-failure faults.
func (a *nodeAdmin) Fault(req wire.FaultRequest) error {
	links := map[string]core.LinkFault{}
	for peer, f := range req.Links {
		lf := core.LinkFault{Loss: f.Loss, DropOut: f.DropOut, DropIn: f.DropIn}
		var err error
		if lf.Delay, err = optDur(f.Delay); err != nil {
			return fmt.Errorf("links.%s.delay: %w", peer, err)
		}
		if lf.Jitter, err = optDur(f.Jitter); err != nil {
			return fmt.Errorf("links.%s.jitter: %w", peer, err)
		}
		if lf.Loss < 0 || lf.Loss > 1 {
			return fmt.Errorf("links.%s.loss must be between 0 and 1", peer)
		}
		links[peer] = lf
	}
	fsync, err := optDur(req.FsyncDelay)
	if err != nil {
		return fmt.Errorf("fsync_delay: %w", err)
	}
	clock, err := optDur(req.ClockOffset)
	if err != nil {
		return fmt.Errorf("clock_offset: %w", err)
	}
	if req.CPUBurn < 0 || req.CPUBurn > 64 {
		return errors.New("cpu_burn must be between 0 and 64")
	}
	a.log.Warn("admin: faults", "links", req.Links, "fsync_delay", fsync, "cpu_burn", req.CPUBurn, "clock_offset", clock)
	a.tr.SetLinkFaults(links)
	for _, n := range a.nodes {
		n.SetFsyncDelay(fsync)
	}
	clockOffset.Store(int64(clock))
	a.burn(req.CPUBurn)
	return nil
}

// burn keeps n goroutines spinning until the next call (a busy CPU).
func (a *nodeAdmin) burn(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopBurn != nil {
		close(a.stopBurn)
		a.stopBurn = nil
	}
	if n == 0 {
		return
	}
	stop := make(chan struct{})
	a.stopBurn = stop
	for i := 0; i < n; i++ {
		go func() {
			x := uint64(1)
			for {
				select {
				case <-stop:
					return
				default:
				}
				for j := 0; j < 100000; j++ {
					x = x*6364136223846793005 + 1442695040888963407
				}
				burnSink.Store(x)
			}
		}()
	}
}

var burnSink atomic.Uint64

func optDur(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	return time.ParseDuration(s)
}

func (a *nodeAdmin) Transfer(ctx context.Context, to string) error {
	a.log.Warn("admin: transferring leadership", "to", to)
	return a.node.TransferLeadership(ctx, to)
}

// Crash exits at once: no WAL close, no graceful shutdown, like kill -9.
// Everything acknowledged is already fsynced, so nothing acknowledged is lost.
func (a *nodeAdmin) Crash() {
	a.log.Warn("admin: crashing now (no clean shutdown)")
	os.Exit(137)
}

func (a *nodeAdmin) Isolate(peers []string) {
	a.log.Warn("admin: isolating", "peers", peers)
	a.tr.Block(peers...)
}

func (a *nodeAdmin) Heal() {
	a.log.Warn("admin: healing partition and clearing faults")
	a.tr.Unblock()
	_ = a.Fault(wire.FaultRequest{})
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}

func envBool(k string, def bool) bool {
	if v, ok := os.LookupEnv(k); ok {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return def
}

func envInt(k string, def int) int {
	if v, ok := os.LookupEnv(k); ok {
		n, err := strconv.Atoi(v)
		if err == nil {
			return n
		}
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(k); ok {
		d, err := time.ParseDuration(v)
		if err == nil {
			return d
		}
	}
	return def
}
