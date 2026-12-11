// Package memstore keeps slots in a Go map instead of a database.
//   - Store is a full slot store (Hold, Confirm, Release, ListOpen) for running
//     the booking API locally and in tests. It only works for one server,
//     because each server would have its own map.
//   - Naive only has Hold, and exists for E2's race test (read, then write).
package memstore

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// table is the shared slot map (plus its lock) both versions use.
type table struct {
	mu    sync.Mutex                 // guards every read/write of slots
	slots map[string]*slotstore.Slot // keyed by "clinic/slot"
}

// newTable copies the given slots into a fresh table.
func newTable(slots []slotstore.Slot) *table {
	t := &table{slots: make(map[string]*slotstore.Slot, len(slots))}
	for _, sl := range slots { // each loop round gets its own sl, so &sl is a fresh slot
		t.slots[key(sl.ClinicID, sl.SlotID)] = &sl
	}
	return t
}

// key builds the map key for one slot, e.g. "clinic-1/10:30".
func key(clinicID, slotID string) string { return clinicID + "/" + slotID }

// Naive holds a slot the way a careless server would: one call to read the
// status, a gap, then a second call to write "held" without checking again.
type Naive struct {
	*table               // embedded so the two versions share the same slot table
	Gap    time.Duration // time between the read and the write (a database round trip)
}

// NewNaive builds a naive store over the given slots.
// Input: slots to seed, and the read-to-write gap. Output: the store.
func NewNaive(slots []slotstore.Slot, gap time.Duration) *Naive {
	return &Naive{table: newTable(slots), Gap: gap}
}

// Hold reads the slot, waits Gap, then writes "held" without re-checking.
// Input: clinic, slot, patient, idempotency key (ignored here).
// Output: a Hold receipt, or ErrNotFound / ErrSlotTaken if the read saw it taken.
func (n *Naive) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	// step 1: read the status (its own short critical section, like one DB call)
	n.mu.Lock()
	s, ok := n.slots[key(clinicID, slotID)]
	open := ok && s.Status == slotstore.StatusOpen
	n.mu.Unlock()

	if !ok {
		return slotstore.Hold{}, slotstore.ErrNotFound
	}
	if !open {
		return slotstore.Hold{}, slotstore.ErrSlotTaken
	}

	// the gap: other requests can read "open" before anyone writes "held"
	time.Sleep(n.Gap)

	// step 2: write "held" without checking again, so the last writer silently wins
	until := time.Now().Add(slotstore.HoldDuration)
	n.mu.Lock()
	s.Status = slotstore.StatusHeld
	s.HeldBy = patientID
	s.HoldUntil = until
	n.mu.Unlock()

	return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until}, nil
}

// Store is a full in-memory slot store. Every method checks and writes in one
// critical section, the in-memory stand-in for DynamoDB's conditional write
// ("set held only if still open").
type Store struct {
	*table                     // embedded so the two versions share the same slot table
	holdKeys map[string]string // "clinic/slot" -> idempotency key of its current hold (DynamoDB's hold_key column)
}

// compile-time check: the build fails if Store stops matching the slotstore.Store interface
var _ slotstore.Store = (*Store)(nil)

// New builds an in-memory store over the given slots.
// Input: slots to seed. Output: the store.
func New(slots []slotstore.Slot) *Store {
	return &Store{table: newTable(slots), holdKeys: make(map[string]string)}
}

// available reports whether a slot can be held right now: it is open, or its
// old hold has run out (expiry is checked here, nothing cleans up old holds).
func available(s *slotstore.Slot, now time.Time) bool {
	return s.Status == slotstore.StatusOpen ||
		(s.Status == slotstore.StatusHeld && now.After(s.HoldUntil))
}

// Hold reserves a slot for HoldDuration if it is open or its old hold expired.
// Same rules as the DynamoDB store. A retry (the slot is still held, or already
// booked, by this patient under this same idempotency key) gets the original
// receipt back and changes nothing, so retrying can't extend a hold.
// Input: clinic, slot, patient, idempotency key (empty = no retry protection).
// Output: a Hold receipt, or ErrNotFound / ErrSlotTaken.
func (m *Store) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	now := time.Now()
	k := key(clinicID, slotID)

	// one lock around both the check and the claim, so no one can sneak in between
	m.mu.Lock()
	defer m.mu.Unlock() // unlock on every return path below

	s, ok := m.slots[k]
	if !ok {
		return slotstore.Hold{}, slotstore.ErrNotFound
	}

	// a retry: still my live hold (or my booking) under my key, so hand back
	// the original receipt with its original expiry and change nothing
	mine := idempotencyKey != "" && s.HeldBy == patientID && m.holdKeys[k] == idempotencyKey
	if mine && (s.Status == slotstore.StatusBooked || (s.Status == slotstore.StatusHeld && now.Before(s.HoldUntil))) {
		return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: s.HoldUntil, Replayed: true}, nil
	}
	if !available(s, now) {
		return slotstore.Hold{}, slotstore.ErrSlotTaken // someone else holds or booked it
	}

	// still holding the lock: claim the slot and remember which request holds it
	until := now.Add(slotstore.HoldDuration)
	s.Status = slotstore.StatusHeld
	s.HeldBy = patientID
	s.HoldUntil = until
	m.holdKeys[k] = idempotencyKey

	return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until}, nil
}

// ListOpen returns the slots of one type at a clinic that can be held now.
// Input: clinicID, apptType. Output: those slots sorted by slot ID (may be empty).
// A slot whose hold expired is returned as open.
func (m *Store) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	open := []slotstore.Slot{} // empty list, not nil, so the API returns [] instead of null
	for _, s := range m.slots {
		if s.ClinicID != clinicID || s.Type != apptType || !available(s, now) {
			continue
		}
		// copy the slot (so callers can't change the map) and show it as open
		c := *s
		c.Status, c.HeldBy, c.HoldUntil = slotstore.StatusOpen, "", time.Time{}
		open = append(open, c)
	}

	// map order is random, so sort to get a stable order (slot IDs are times)
	sort.Slice(open, func(i, j int) bool { return open[i].SlotID < open[j].SlotID })
	return open, nil
}

// Confirm turns a live hold into a booking.
// Input: the Hold receipt. Output: nil, or ErrHoldExpired if the hold ran out,
// belongs to someone else, or the slot doesn't exist. Confirming a slot this
// patient already booked returns nil, so a retry after a lost reply is safe.
func (m *Store) Confirm(ctx context.Context, h slotstore.Hold) error {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.slots[key(h.ClinicID, h.SlotID)]
	if !ok {
		return slotstore.ErrHoldExpired
	}

	mine := s.HeldBy == h.PatientID
	switch {
	case s.Status == slotstore.StatusBooked && mine:
		return nil // already booked by this patient: a retry, report success again
	case s.Status == slotstore.StatusHeld && mine && now.Before(s.HoldUntil):
		s.Status = slotstore.StatusBooked
		// HoldUntil stays, so a retried Hold can return the original receipt;
		// booked slots are never treated as free, whatever HoldUntil says
		return nil
	}
	return slotstore.ErrHoldExpired
}

// Release gives a held slot back to the pool early.
// Input: the Hold receipt. Output: nil, or ErrHoldExpired if this patient no
// longer has a live hold on it (expired, booked, or someone else's).
func (m *Store) Release(ctx context.Context, h slotstore.Hold) error {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.slots[key(h.ClinicID, h.SlotID)]
	if !ok || s.Status != slotstore.StatusHeld || s.HeldBy != h.PatientID || !now.Before(s.HoldUntil) {
		return slotstore.ErrHoldExpired
	}

	// back to open, with no owner, no expiry, and no hold key
	s.Status, s.HeldBy, s.HoldUntil = slotstore.StatusOpen, "", time.Time{}
	delete(m.holdKeys, key(h.ClinicID, h.SlotID))
	return nil
}
