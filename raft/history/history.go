// Package history records what clients asked and were told, one JSON line per
// operation. The load generator writes it; the correctness check (raftcheck)
// and the linearizability check (Porcupine) read it.
//
// Each line has the operation's start and end time as the CLIENT saw them.
// That is what linearizability is defined over: every operation must appear
// to take effect at one instant between its start and its end.
package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Op kinds.
const (
	OpHold    = "hold"
	OpConfirm = "confirm"
	OpRelease = "release"
	OpList    = "list"
)

// Outcomes. "unknown" means the client never got a definite answer (timeout,
// store unavailable): the operation may or may not have taken effect.
const (
	OK             = "ok"
	SlotTaken      = "slot_taken"
	PatientHasHold = "patient_has_hold"
	NotFound       = "not_found"
	HoldExpired    = "hold_expired"
	Unknown        = "unknown"
	Error          = "error"
	// Busy: the store shed the request under overload. It definitely had no
	// effect, so checkers may drop it from the history.
	Busy = "busy"
)

// Op is one client operation.
type Op struct {
	Client  int    `json:"client"` // which simulated client (for Porcupine's per-client order)
	Op      string `json:"op"`
	Clinic  string `json:"clinic"`
	Slot    string `json:"slot"` // slot ID or dose pool ID
	Patient string `json:"patient,omitempty"`
	Key     string `json:"key,omitempty"` // idempotency key (hold)
	Start   int64  `json:"start"`         // unix nanoseconds (from Now), when the client sent it
	End     int64  `json:"end"`           // unix nanoseconds (from Now), when the client got the answer
	Outcome string `json:"outcome"`
	// ExpiresAt is the hold receipt's expiry (hold ok) or the receipt sent
	// (confirm/release); unix nanoseconds, 0 if none.
	ExpiresAt int64 `json:"expires_at,omitempty"`
	// Open lists the slot IDs a list op returned.
	Open []string `json:"open,omitempty"`
	// Attempts is how many HTTP attempts the client needed (retries + 1).
	Attempts int `json:"attempts,omitempty"`
}

// Duration is how long the client waited.
func (o Op) Duration() time.Duration { return time.Duration(o.End - o.Start) }

// Writer appends ops to a file as JSON lines. Safe for concurrent use.
type Writer struct {
	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
	n  int
}

// Create opens path for writing (truncating it).
func Create(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, w: bufio.NewWriterSize(f, 1<<20)}, nil
}

// Add records one op.
func (w *Writer) Add(op Op) error {
	b, err := json.Marshal(op)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n++
	if _, err := w.w.Write(b); err != nil {
		return err
	}
	return w.w.WriteByte('\n')
}

// Count returns how many ops were written.
func (w *Writer) Count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// Close flushes and closes the file.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.w.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Read loads every op from a JSON-lines reader.
func Read(r io.Reader) ([]Op, error) {
	var ops []Op
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	line := 0
	for sc.Scan() {
		line++
		b := sc.Bytes()
		if len(b) == 0 {
			continue
		}
		var op Op
		if err := json.Unmarshal(b, &op); err != nil {
			return nil, fmt.Errorf("history line %d: %w", line, err)
		}
		ops = append(ops, op)
	}
	return ops, sc.Err()
}

// ReadFiles loads and concatenates several history files (e.g. one per
// load-generator worker machine).
func ReadFiles(paths ...string) ([]Op, error) {
	var all []Op
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		ops, err := Read(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		all = append(all, ops...)
	}
	return all, nil
}
