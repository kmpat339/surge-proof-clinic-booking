// Package booking is the replicated state machine of the Raft slot store:
// clinics' slots and dose pools, holds, bookings, and idempotency records.
//
// Every node applies the same committed log entries in the same order, so the
// state machine must be deterministic: the same entries must always produce
// the same state on every node. The rule that matters most is time. A node
// never reads its own clock while applying. The leader stamps each log entry
// with its clock when it proposes it, and hold expiry is decided against that
// stamp, so all three nodes agree on whether a hold had expired.
package booking

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// CmdType is the kind of command in a log entry.
type CmdType uint8

const (
	CmdSeedSlot  CmdType = iota + 1 // create a one-of-a-kind slot
	CmdSeedPool                     // create a dose pool with N doses
	CmdHold                         // hold a slot, or one dose if the ID is a pool
	CmdConfirm                      // turn a live hold into a booking
	CmdRelease                      // give a held slot or dose back early
	CmdSetPolicy                    // change a store-wide rule (replicated, so every node applies it at the same point)
	// Escrow (Multi-Raft dose pools split into one share per group). Each
	// carries a transfer ID in IdemKey and the dose count in Total, and is
	// idempotent, so the rebalancer may retry any of them.
	CmdEscrowDebit  // take Total doses out of this group's share (Patient = target group); fails if not enough are free
	CmdEscrowCredit // add Total doses to this group's share
	CmdEscrowSettle // the transfer's credit is done: forget the outgoing record
)

// Policy bits for CmdSetPolicy (carried in Command.Total).
const (
	// PolicyOneHoldPerPatient: a patient may have only one unconfirmed hold at a
	// time. On by default (proposal §5.1). The DynamoDB store does not enforce it
	// yet, so E6 turns it off for a like-for-like comparison.
	PolicyOneHoldPerPatient uint32 = 1 << 0

	DefaultPolicy = PolicyOneHoldPerPatient
)

// Command is one client request inside a log entry.
type Command struct {
	Type    CmdType
	ReqID   uint64 // routes the result back to the waiting request on the proposing leader
	Clinic  string
	ID      string // slot ID or pool ID
	Patient string
	IdemKey string    // Hold only
	ApptTyp string    // seeds only
	Start   time.Time // seeds only
	Total   uint32    // SeedPool: number of doses; SetPolicy: policy bits
	Expires time.Time // Confirm/Release: ExpiresAt from the hold receipt; checked only if set (fencing)
}

// Code is the outcome of applying a command.
type Code uint8

const (
	OK Code = iota
	CodeNotFound
	CodeSlotTaken
	CodeHoldExpired
	CodePatientHasHold
	CodeBadRequest
)

// Err converts a code to the shared slotstore errors, so callers can use
// errors.Is no matter which store is underneath.
func (c Code) Err() error {
	switch c {
	case OK:
		return nil
	case CodeNotFound:
		return slotstore.ErrNotFound
	case CodeSlotTaken:
		return slotstore.ErrSlotTaken
	case CodeHoldExpired:
		return slotstore.ErrHoldExpired
	case CodePatientHasHold:
		return slotstore.ErrPatientHasHold
	}
	return ErrBadRequest
}

// ErrBadRequest means a command was malformed (e.g. seeding an existing ID).
var ErrBadRequest = errors.New("booking: bad request")

// Result is what applying one command produced.
type Result struct {
	Code Code
	Hold slotstore.Hold // set when a Hold succeeds (or is replayed)
}

// Batch is the payload of one log entry: many commands, one leader timestamp.
type Batch struct {
	Stamp time.Time // leader's clock when it proposed this entry
	Cmds  []Command
}

const batchVersion = 1

// EncodeBatch serializes a batch for the log.
func EncodeBatch(b Batch) []byte {
	out := make([]byte, 0, 32+len(b.Cmds)*64)
	out = append(out, batchVersion)
	out = binary.BigEndian.AppendUint64(out, uint64(b.Stamp.UnixNano()))
	out = binary.AppendUvarint(out, uint64(len(b.Cmds)))
	for _, c := range b.Cmds {
		out = append(out, byte(c.Type))
		out = binary.BigEndian.AppendUint64(out, c.ReqID)
		out = appendStr(out, c.Clinic)
		out = appendStr(out, c.ID)
		out = appendStr(out, c.Patient)
		out = appendStr(out, c.IdemKey)
		out = appendStr(out, c.ApptTyp)
		out = binary.BigEndian.AppendUint64(out, uint64(unixNano(c.Start)))
		out = binary.BigEndian.AppendUint32(out, c.Total)
		out = binary.BigEndian.AppendUint64(out, uint64(unixNano(c.Expires)))
	}
	return out
}

// DecodeBatch is the inverse of EncodeBatch.
func DecodeBatch(p []byte) (Batch, error) {
	r := reader{b: p}
	if v := r.u8(); v != batchVersion {
		return Batch{}, errors.New("booking: unknown batch version")
	}
	b := Batch{Stamp: time.Unix(0, int64(r.u64())).UTC()}
	n := r.uvarint()
	if r.err == nil && n > uint64(len(r.b)) {
		return Batch{}, errors.New("booking: corrupt batch")
	}
	b.Cmds = make([]Command, 0, n)
	for i := uint64(0); i < n && r.err == nil; i++ {
		c := Command{
			Type:    CmdType(r.u8()),
			ReqID:   r.u64(),
			Clinic:  r.str(),
			ID:      r.str(),
			Patient: r.str(),
			IdemKey: r.str(),
			ApptTyp: r.str(),
		}
		c.Start = fromUnixNano(int64(r.u64()))
		c.Total = r.u32()
		c.Expires = fromUnixNano(int64(r.u64()))
		b.Cmds = append(b.Cmds, c)
	}
	if r.err != nil {
		return Batch{}, r.err
	}
	return b, nil
}

func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromUnixNano(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

var errShort = errors.New("booking: truncated batch")

type reader struct {
	b   []byte
	err error
}

func (r *reader) u8() uint8 {
	if r.err != nil || len(r.b) < 1 {
		r.err = errShort
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) u32() uint32 {
	if r.err != nil || len(r.b) < 4 {
		r.err = errShort
		return 0
	}
	v := binary.BigEndian.Uint32(r.b)
	r.b = r.b[4:]
	return v
}

func (r *reader) u64() uint64 {
	if r.err != nil || len(r.b) < 8 {
		r.err = errShort
		return 0
	}
	v := binary.BigEndian.Uint64(r.b)
	r.b = r.b[8:]
	return v
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errShort
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) str() string {
	n := r.uvarint()
	if r.err != nil || uint64(len(r.b)) < n {
		r.err = errShort
		return ""
	}
	v := string(r.b[:n])
	r.b = r.b[n:]
	return v
}
