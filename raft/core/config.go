package core

import (
	"errors"
	"time"
)

// Config tunes one node. Zero values get the defaults in withDefaults.
type Config struct {
	ID      string   // this node's ID
	Peers   []string // every node ID in the cluster, including this one
	DataDir string   // where the WAL lives
	Fsync   bool     // fsync the WAL (true in every real run; false only in fast tests)

	// HeartbeatInterval is how often the leader proves it is alive.
	HeartbeatInterval time.Duration
	// ElectionTimeout is the minimum time a follower waits without hearing from
	// a leader before trying to become one. Each wait is randomized in
	// [ElectionTimeout, 2*ElectionTimeout) so two nodes rarely time out together.
	ElectionTimeout time.Duration
	// LeaseMargin is subtracted from a leader lease to cover clock drift
	// between nodes (see lease logic in node.go).
	LeaseMargin time.Duration

	// MaxEntriesPerMsg caps how many log entries one AppendEntries carries.
	MaxEntriesPerMsg int
	// MaxInflight caps how many AppendEntries a leader sends to one follower
	// before hearing back (the pipelining window).
	MaxInflight int

	// PreVote and CheckQuorum are on by default; experiments can turn them off
	// to show what they prevent.
	DisablePreVote     bool
	DisableCheckQuorum bool

	// SegmentBytes is the size at which the WAL moves to a new segment file.
	// Only whole segments are deleted after a snapshot.
	SegmentBytes int64
	// DisablePreallocate turns off WAL segment preallocation (on by default
	// on Linux, where it lets fdatasync skip metadata). For the E6 ablation.
	DisablePreallocate bool
	// SnapshotKeep is how many log entries the leader keeps in memory below a
	// new snapshot, so a follower that is only slightly behind gets entries
	// instead of a whole snapshot.
	SnapshotKeep int

	// PreferredLeader, if set, is the node that should lead when it is healthy
	// and caught up (e.g. the one in the same availability zone as most
	// clients). Another leader hands leadership to it with a transfer, which
	// costs no election timeout. Empty = no preference.
	PreferredLeader string

	// Logf, if set, receives debug logs (role changes, elections).
	Logf func(format string, args ...any)

	// OnFsync, if set, is called after every WAL sync with how long the write
	// and fsync took and how many queued disk operations it covered (group
	// commit). It runs on the disk goroutine and must be cheap.
	OnFsync func(d time.Duration, ops int)
	// OnCommit, if set, is called on the leader for each batch of appended
	// entries once they commit, with the time from append to commit (own fsync
	// plus replication to a majority). It runs on the event loop; keep it cheap.
	OnCommit func(d time.Duration)
	// OnSnapshot, if set, is called after a local snapshot file is durable,
	// with its size and how long writing it took. It runs on the event loop.
	OnSnapshot func(bytes int, d time.Duration)
}

func (c Config) withDefaults() (Config, error) {
	if c.ID == "" {
		return c, errors.New("core: Config.ID is required")
	}
	found := false
	for _, p := range c.Peers {
		if p == c.ID {
			found = true
		}
	}
	if !found {
		return c, errors.New("core: Config.Peers must include Config.ID")
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 100 * time.Millisecond
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = time.Second // same as hashicorp/raft's default, as the proposal assumed
	}
	if c.LeaseMargin == 0 {
		c.LeaseMargin = c.ElectionTimeout / 10
	}
	if c.ElectionTimeout <= 2*c.HeartbeatInterval {
		return c, errors.New("core: ElectionTimeout must be well above HeartbeatInterval")
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = 512
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 64
	}
	if c.SegmentBytes == 0 {
		c.SegmentBytes = DefaultSegmentBytes
	}
	if c.SnapshotKeep == 0 {
		c.SnapshotKeep = 512
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	return c, nil
}
