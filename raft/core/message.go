package core

import "fmt"

// MsgType is the kind of Raft message.
//
// Messages are one-way: a request and its response are two separate messages,
// not an RPC call that blocks. That is what makes pipelining possible: the
// leader can send AppendEntries #2 before the response to #1 comes back.
type MsgType uint8

const (
	MsgApp           MsgType = iota + 1 // AppendEntries: leader -> follower
	MsgAppResp                          // follower -> leader
	MsgHeartbeat                        // leader -> follower: "I am alive", plus the commit index
	MsgHeartbeatResp                    // follower -> leader
	MsgVote                             // RequestVote: candidate -> everyone
	MsgVoteResp                         //
	MsgPreVote                          // "would you vote for me?" without bumping anyone's term
	MsgPreVoteResp                      //
	// MsgSnap is InstallSnapshot: leader -> a follower that needs entries the
	// leader has already compacted away. The follower answers with MsgAppResp.
	MsgSnap
	// MsgTimeoutNow is leadership transfer (Raft thesis §3.10): the leader
	// tells an up-to-date follower to start an election right away.
	MsgTimeoutNow
)

// voteTransfer in a MsgVote's Ctx marks an election started by MsgTimeoutNow.
// Voters grant it even while they still hear from the old leader (the old
// leader asked for it, and gave up its lease first).
const voteTransfer = 1

var msgNames = map[MsgType]string{
	MsgApp: "App", MsgAppResp: "AppResp", MsgHeartbeat: "Heartbeat", MsgHeartbeatResp: "HeartbeatResp",
	MsgVote: "Vote", MsgVoteResp: "VoteResp", MsgPreVote: "PreVote", MsgPreVoteResp: "PreVoteResp", MsgSnap: "Snap", MsgTimeoutNow: "TimeoutNow",
}

func (t MsgType) String() string {
	if s, ok := msgNames[t]; ok {
		return s
	}
	return fmt.Sprintf("Msg(%d)", t)
}

// Message is every Raft message in one struct; each type uses some fields.
//
//	MsgApp:          Index=prevLogIndex, LogTerm=prevLogTerm, Entries, Commit, Ctx
//	MsgAppResp:      Index=highest index now matching the leader (on success) or the
//	                 rejected prevLogIndex (on Reject), Hint/HintTerm=where to retry, Ctx
//	MsgHeartbeat:    Commit (capped at what this follower is known to have), Ctx
//	MsgHeartbeatResp: Ctx
//	MsgVote/PreVote: Index=lastLogIndex, LogTerm=lastLogTerm
//	MsgVote:         Ctx=voteTransfer if the leader asked for this election (MsgTimeoutNow)
//	*VoteResp:       Reject=false means granted
//	MsgSnap:         Index/LogTerm=last entry the snapshot covers, Snap=state machine data,
//	                 Commit, Ctx; answered by MsgAppResp with Index=Index
//
// Ctx is a counter the leader stamps on every message it sends. A follower
// echoes it back. When a majority has echoed round N, the leader knows it was
// still the leader at the moment it sent round N; leader leases and ReadIndex
// are built on that.
type Message struct {
	Type     MsgType
	From, To string
	Term     uint64
	LogTerm  uint64
	Index    uint64
	Commit   uint64
	Entries  []Entry
	Reject   bool
	Hint     uint64
	HintTerm uint64
	Ctx      uint64
	Snap     []byte
	// Group is the Raft group (Multi-Raft): several independent groups share
	// one transport, and Mux routes each message to its group's node.
	Group uint32
}

func (m Message) String() string {
	return fmt.Sprintf("%s %s->%s t=%d idx=%d lt=%d c=%d n=%d rej=%v hint=%d/%d ctx=%d",
		m.Type, m.From, m.To, m.Term, m.Index, m.LogTerm, m.Commit, len(m.Entries), m.Reject, m.Hint, m.HintTerm, m.Ctx)
}

// isResponse reports whether m answers an earlier message.
func (m Message) isResponse() bool {
	switch m.Type {
	case MsgAppResp, MsgHeartbeatResp, MsgVoteResp, MsgPreVoteResp:
		return true
	}
	return false
}

func encodeMessage(e *encoder, m Message) {
	e.u8(uint8(m.Type))
	e.str(m.From)
	e.str(m.To)
	e.u64(m.Term)
	e.u64(m.LogTerm)
	e.u64(m.Index)
	e.u64(m.Commit)
	e.boolean(m.Reject)
	e.u64(m.Hint)
	e.u64(m.HintTerm)
	e.u64(m.Ctx)
	e.uvarint(uint64(len(m.Entries)))
	for _, en := range m.Entries {
		e.entry(en)
	}
	e.bytes(m.Snap)
	e.uvarint(uint64(m.Group))
}

func decodeMessage(b []byte) (Message, error) {
	d := decoder{b: b}
	m := Message{
		Type:     MsgType(d.u8()),
		From:     d.str(),
		To:       d.str(),
		Term:     d.u64(),
		LogTerm:  d.u64(),
		Index:    d.u64(),
		Commit:   d.u64(),
		Reject:   d.boolean(),
		Hint:     d.u64(),
		HintTerm: d.u64(),
		Ctx:      d.u64(),
	}
	n := d.uvarint()
	if d.err == nil && n > 0 {
		if n > uint64(len(d.b)) { // each entry is at least 1 byte; reject absurd counts
			return Message{}, errShort
		}
		m.Entries = make([]Entry, n)
		for i := range m.Entries {
			m.Entries[i] = d.entry()
		}
	}
	if snap := d.bytes(); len(snap) > 0 {
		m.Snap = snap
	}
	m.Group = uint32(d.uvarint())
	if d.err != nil {
		return Message{}, d.err
	}
	return m, nil
}
