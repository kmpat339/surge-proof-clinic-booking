// Package core is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014; Ongaro's PhD thesis, 2014), built for
// the surge-proof clinic booking project.
//
// It includes the extensions from the thesis that production systems use:
// Pre-Vote, CheckQuorum, leader leases, ReadIndex, pipelined replication,
// batching, group-commit fsync, and snapshots with log compaction
// (InstallSnapshot for followers that fall behind). It does not include
// membership changes: the cluster is a fixed set of nodes.
//
// The package knows nothing about bookings. It replicates opaque []byte
// commands; the booking state machine lives in raft/booking.
package core

import "fmt"

// EntryType says what a log entry is for.
type EntryType uint8

const (
	// EntryNormal carries a command from the state machine (a batch of bookings).
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader. Raft only lets a leader commit
	// entries from its own term by counting replicas (§5.4.2, "Figure 8"), so a
	// new leader commits a no-op first; that also commits everything before it.
	EntryNoop
	// EntrySnapshot is never in the log. Applied() delivers it when the state
	// machine must replace its whole state with Data: at startup (the newest
	// snapshot on disk) and when a follower installs a snapshot from the leader.
	// Index and Term are the last log entry the snapshot covers.
	EntrySnapshot
)

// Snapshot is the state machine's state after applying every entry up to and
// including Index. Data is opaque to Raft.
type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

// Entry is one slot in the replicated log. Index starts at 1.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

func (e Entry) String() string {
	return fmt.Sprintf("{i=%d t=%d type=%d len=%d}", e.Index, e.Term, e.Type, len(e.Data))
}

// HardState is the part of a node's state that must be on disk before the node
// answers anyone: its current term and who it voted for in that term.
// Losing either could let a node vote twice in one term and elect two leaders.
type HardState struct {
	Term uint64
	Vote string // node ID voted for in Term; "" if none
}

// Role is what a node currently is.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}
