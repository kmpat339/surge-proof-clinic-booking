package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"time"
)

// The binary protocol carries the four hot operations (hold, confirm,
// release, list) between the booking service and the Raft nodes over
// persistent TCP connections. Compared with HTTP/JSON it saves the HTTP
// request parsing, the JSON encoding on both sides and one connection per
// in-flight request: many requests share a connection (each carries an ID and
// answers can come back in any order), and the writer flushes a whole batch
// of answers with one system call. Seeding, policy and status stay on HTTP.
//
//	request  = length(4) | version(1) | id(8) | op(1) | fields
//	response = length(4) | id(8) | code(1) | fields
//
// Integers are big-endian; strings are uvarint length + bytes; times are Unix
// nanoseconds (0 = zero time). length counts the bytes after itself.

// BinVersion is the request format version.
const BinVersion = 1

// MaxBinFrame bounds one frame (a list of a huge clinic is the largest).
const MaxBinFrame = 64 << 20

// Binary operations.
const (
	BinHold    uint8 = 1
	BinConfirm uint8 = 2
	BinRelease uint8 = 3
	BinList    uint8 = 4
)

// Binary answer codes. BinOK carries the operation's result; the others are
// the error codes of the HTTP API (CodeSlotTaken etc.).
const (
	BinOK uint8 = iota
	BinSlotTaken
	BinPatientHasHold
	BinNotFound
	BinHoldExpired
	BinNotLeader
	BinRetry
	BinBadRequest
	BinInternal
	BinBusy
)

var binCodes = []string{"", CodeSlotTaken, CodePatientHasHold, CodeNotFound, CodeHoldExpired,
	CodeNotLeader, CodeRetry, CodeBadRequest, CodeInternal, CodeBusy}

// BinCodeName returns the HTTP API error code for a binary code ("" for OK).
func BinCodeName(c uint8) string {
	if int(c) < len(binCodes) {
		return binCodes[c]
	}
	return CodeInternal
}

// BinCodeOf returns the binary code for an HTTP API error code.
func BinCodeOf(code string) uint8 {
	for i, c := range binCodes {
		if c == code && i > 0 {
			return uint8(i)
		}
	}
	return BinInternal
}

// BinRequest is one request. Hold uses IdempotencyKey; Confirm and Release
// use ExpiresAt; List uses ClinicID and Type.
type BinRequest struct {
	ID             uint64
	Op             uint8
	ClinicID       string
	SlotID         string
	PatientID      string
	IdempotencyKey string
	ExpiresAt      time.Time
	Type           string
}

// BinResponse is one answer. On BinOK, Hold answers carry Receipt and List
// answers carry Slots. On BinNotLeader, Leader and LeaderAddr name the
// leader (LeaderAddr is its HTTP API address); on other errors Message may
// explain.
type BinResponse struct {
	ID         uint64
	Code       uint8
	Receipt    Receipt
	Slots      []Slot
	Leader     string
	LeaderAddr string
	Message    string
}

// ErrBinFrame means a frame could not be decoded.
var ErrBinFrame = errors.New("wire: bad binary frame")

// AppendRequest appends the frame for r to b.
func AppendRequest(b []byte, r *BinRequest) []byte {
	start := len(b)
	b = append(b, 0, 0, 0, 0, BinVersion)
	b = binary.BigEndian.AppendUint64(b, r.ID)
	b = append(b, r.Op)
	switch r.Op {
	case BinHold:
		b = appendStr(b, r.ClinicID)
		b = appendStr(b, r.SlotID)
		b = appendStr(b, r.PatientID)
		b = appendStr(b, r.IdempotencyKey)
	case BinConfirm, BinRelease:
		b = appendStr(b, r.ClinicID)
		b = appendStr(b, r.SlotID)
		b = appendStr(b, r.PatientID)
		b = appendTime(b, r.ExpiresAt)
	case BinList:
		b = appendStr(b, r.ClinicID)
		b = appendStr(b, r.Type)
	}
	binary.BigEndian.PutUint32(b[start:], uint32(len(b)-start-4))
	return b
}

// DecodeRequest decodes a request body (the bytes after the length).
func DecodeRequest(p []byte) (BinRequest, error) {
	d := dec{b: p}
	if v := d.u8(); v != BinVersion {
		return BinRequest{}, ErrBinFrame
	}
	r := BinRequest{ID: d.u64(), Op: d.u8()}
	switch r.Op {
	case BinHold:
		r.ClinicID, r.SlotID, r.PatientID, r.IdempotencyKey = d.str(), d.str(), d.str(), d.str()
	case BinConfirm, BinRelease:
		r.ClinicID, r.SlotID, r.PatientID = d.str(), d.str(), d.str()
		r.ExpiresAt = d.time()
	case BinList:
		r.ClinicID, r.Type = d.str(), d.str()
	default:
		if d.err == nil {
			d.err = ErrBinFrame
		}
	}
	if d.err != nil {
		return BinRequest{ID: r.ID}, d.err
	}
	return r, nil
}

// AppendResponse appends the frame for r (answering op) to b.
func AppendResponse(b []byte, op uint8, r *BinResponse) []byte {
	start := len(b)
	b = append(b, 0, 0, 0, 0)
	b = binary.BigEndian.AppendUint64(b, r.ID)
	b = append(b, r.Code)
	switch {
	case r.Code == BinOK && op == BinHold:
		b = appendStr(b, r.Receipt.ClinicID)
		b = appendStr(b, r.Receipt.SlotID)
		b = appendStr(b, r.Receipt.PatientID)
		b = appendTime(b, r.Receipt.ExpiresAt)
		if r.Receipt.Replayed {
			b = append(b, 1) // optional trailing flag: older decoders ignore it
		}
	case r.Code == BinOK && op == BinList:
		b = binary.AppendUvarint(b, uint64(len(r.Slots)))
		for _, s := range r.Slots {
			b = appendStr(b, s.ClinicID)
			b = appendStr(b, s.SlotID)
			b = appendStr(b, s.Type)
			b = appendTime(b, s.Start)
		}
	case r.Code == BinNotLeader:
		b = appendStr(b, r.Leader)
		b = appendStr(b, r.LeaderAddr)
	case r.Code != BinOK:
		b = appendStr(b, r.Message)
	}
	binary.BigEndian.PutUint32(b[start:], uint32(len(b)-start-4))
	return b
}

// DecodeResponse decodes a response body for a request of kind op.
func DecodeResponse(p []byte, op uint8) (BinResponse, error) {
	d := dec{b: p}
	r := BinResponse{ID: d.u64(), Code: d.u8()}
	switch {
	case r.Code == BinOK && op == BinHold:
		r.Receipt = Receipt{ClinicID: d.str(), SlotID: d.str(), PatientID: d.str(), ExpiresAt: d.time()}
		if d.err == nil && len(d.b) > 0 {
			r.Receipt.Replayed = d.u8() == 1
		}
	case r.Code == BinOK && op == BinList:
		n := d.uvarint()
		if d.err == nil && n > uint64(len(d.b)) {
			d.err = ErrBinFrame
		}
		if d.err == nil {
			r.Slots = make([]Slot, 0, n)
			for i := uint64(0); i < n && d.err == nil; i++ {
				r.Slots = append(r.Slots, Slot{ClinicID: d.str(), SlotID: d.str(), Type: d.str(), Start: d.time()})
			}
		}
	case r.Code == BinNotLeader:
		r.Leader, r.LeaderAddr = d.str(), d.str()
	case r.Code != BinOK:
		r.Message = d.str()
	}
	if d.err != nil {
		return BinResponse{ID: r.ID}, d.err
	}
	return r, nil
}

// PeekResponseID returns the request ID of a response body without decoding
// the rest (the client needs it to know which request the answer is for).
func PeekResponseID(p []byte) (uint64, bool) {
	if len(p) < 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(p), true
}

// ReadFrame reads one length-prefixed frame body into buf (grown if needed).
func ReadFrame(r io.Reader, buf []byte) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > MaxBinFrame {
		return nil, ErrBinFrame
	}
	if cap(buf) < int(n) {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	_, err := io.ReadFull(r, buf)
	return buf, err
}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendTime(b []byte, t time.Time) []byte {
	var n int64
	if !t.IsZero() {
		n = t.UnixNano()
	}
	return binary.BigEndian.AppendUint64(b, uint64(n))
}

type dec struct {
	b   []byte
	err error
}

func (d *dec) u8() uint8 {
	if d.err != nil || len(d.b) < 1 {
		d.err = ErrBinFrame
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *dec) u64() uint64 {
	if d.err != nil || len(d.b) < 8 {
		d.err = ErrBinFrame
		return 0
	}
	v := binary.BigEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

func (d *dec) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = ErrBinFrame
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *dec) str() string {
	n := d.uvarint()
	if d.err != nil || uint64(len(d.b)) < n {
		d.err = ErrBinFrame
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}

func (d *dec) time() time.Time {
	n := int64(d.u64())
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}
