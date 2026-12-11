package booking

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// IdemTTL is how long an idempotency record is kept. It must outlive a hold
// (5 min) plus any client retrying, so a late retry still gets the original
// answer instead of booking again.
const IdemTTL = 15 * time.Minute

// slot is a one-of-a-kind appointment.
type slot struct {
	slotstore.Slot
	bookedHold time.Time // ExpiresAt of the hold that became this booking (makes Confirm retry-safe)
}

// pool is a quantity item: N interchangeable doses at one clinic.
type pool struct {
	clinic, id, typ string
	start           time.Time
	total           uint32
	remaining       uint32
	holds           map[string]doseHold // patient -> their dose
	expiryQ         []doseExpiry        // FIFO: stamps never go backwards, so expiries are in order
}

type doseHold struct {
	expires time.Time
	booked  bool
}

type doseExpiry struct {
	patient string
	expires time.Time
}

// activeHold is the one unconfirmed hold a patient may have.
type activeHold struct {
	key     string // clinic/id of the slot or pool
	expires time.Time
}

type idemRecord struct{ res Result }

type idemExpiry struct {
	key string
	at  time.Time
}

// Outcome pairs a command's request ID with its result.
type Outcome struct {
	ReqID  uint64
	Result Result
}

// Stats are counters for metrics and experiment reports.
type Stats struct {
	HoldsGranted, HoldsRejected, Confirms, Releases, Expired, Replays uint64
}

// FSM is the booking state machine. Apply is called by one goroutine, in log
// order; reads may come from any goroutine.
type FSM struct {
	mu       sync.RWMutex
	slots    map[string]*slot
	pools    map[string]*pool
	byClinic map[string][]string // clinic -> keys of its slots and pools, in seed order
	active   map[string]activeHold
	idem     map[string]idemRecord
	idemQ    []idemExpiry
	now      time.Time // effective time of the last applied entry
	policy   uint32    // PolicyX bits, changed only through the log
	applied  uint64
	stats    Stats
	notify   chan struct{} // closed and replaced after every Apply

	// Escrow transfers (see escrow.go): debited here but not yet settled, and
	// credits already applied (by transfer ID, so a retried credit is a no-op).
	outgoing map[string]Transfer
	credited map[string]bool

	// ListOpen cache (see listCache below). clinicVer counts changes per
	// clinic; a cached list is reused while its clinic's version is unchanged
	// and no hold in it has expired since.
	clinicVer map[string]uint64
	listMu    sync.Mutex
	lists     map[string]listEntry
}

// listEntry is one cached ListOpen answer.
type listEntry struct {
	ver        uint64
	at         time.Time // the time it was computed for
	validUntil time.Time // the first moment a hold in the clinic expires after at
	out        []slotstore.Slot
}

// NewFSM returns an empty state machine.
func NewFSM() *FSM {
	return &FSM{
		slots:    map[string]*slot{},
		pools:    map[string]*pool{},
		byClinic: map[string][]string{},
		active:   map[string]activeHold{},
		idem:     map[string]idemRecord{},
		policy:   DefaultPolicy,
		notify:   make(chan struct{}),

		clinicVer: map[string]uint64{},
		lists:     map[string]listEntry{},
		outgoing:  map[string]Transfer{},
		credited:  map[string]bool{},
	}
}

func key(clinic, id string) string { return clinic + "/" + id }

// Apply applies one committed log entry and returns the result of each
// command in it. It must be called with entries in log order. An
// EntrySnapshot replaces the whole state (Raft delivers one at startup and
// when this node installs a snapshot from the leader).
func (f *FSM) Apply(e core.Entry) ([]Outcome, error) {
	if e.Type == core.EntrySnapshot {
		return nil, f.restoreEntry(e)
	}
	f.mu.Lock()
	defer func() {
		f.applied = e.Index
		close(f.notify)
		f.notify = make(chan struct{})
		f.mu.Unlock()
	}()
	if e.Type != core.EntryNormal || len(e.Data) == 0 {
		return nil, nil
	}
	b, err := DecodeBatch(e.Data)
	if err != nil {
		// Every node fails the same way on the same bytes, so skipping keeps
		// replicas identical; but it means a bug, so report it.
		return nil, fmt.Errorf("booking: entry %d: %w", e.Index, err)
	}
	// Time never goes backwards in the state machine, even if a new leader's
	// clock is behind the old one's.
	if b.Stamp.After(f.now) {
		f.now = b.Stamp
	}
	f.gcIdem()
	out := make([]Outcome, len(b.Cmds))
	for i, c := range b.Cmds {
		out[i] = Outcome{ReqID: c.ReqID, Result: f.apply(c)}
	}
	return out, nil
}

func (f *FSM) apply(c Command) Result {
	if c.Type != CmdSetPolicy {
		f.clinicVer[c.Clinic]++ // anything in this clinic may have changed
	}
	switch c.Type {
	case CmdSeedSlot:
		return f.seedSlot(c)
	case CmdSeedPool:
		return f.seedPool(c)
	case CmdHold:
		return f.hold(c)
	case CmdConfirm:
		return f.confirm(c)
	case CmdRelease:
		return f.release(c)
	case CmdSetPolicy:
		f.policy = c.Total
		return Result{}
	case CmdEscrowDebit:
		return f.escrowDebit(c)
	case CmdEscrowCredit:
		return f.escrowCredit(c)
	case CmdEscrowSettle:
		delete(f.outgoing, c.IdemKey)
		return Result{}
	}
	return Result{Code: CodeBadRequest}
}

func (f *FSM) seedSlot(c Command) Result {
	k := key(c.Clinic, c.ID)
	if _, ok := f.slots[k]; ok {
		return Result{Code: CodeBadRequest}
	}
	if _, ok := f.pools[k]; ok {
		return Result{Code: CodeBadRequest}
	}
	f.slots[k] = &slot{Slot: slotstore.Slot{
		ClinicID: c.Clinic, SlotID: c.ID, Type: c.ApptTyp, Start: c.Start, Status: slotstore.StatusOpen,
	}}
	f.byClinic[c.Clinic] = append(f.byClinic[c.Clinic], k)
	return Result{}
}

func (f *FSM) seedPool(c Command) Result {
	k := key(c.Clinic, c.ID)
	if _, ok := f.slots[k]; ok {
		return Result{Code: CodeBadRequest}
	}
	if _, ok := f.pools[k]; ok {
		return Result{Code: CodeBadRequest}
	}
	f.pools[k] = &pool{clinic: c.Clinic, id: c.ID, typ: c.ApptTyp, start: c.Start,
		total: c.Total, remaining: c.Total, holds: map[string]doseHold{}}
	f.byClinic[c.Clinic] = append(f.byClinic[c.Clinic], k)
	return Result{}
}

// ---------------------------------------------------------------- hold

func (f *FSM) hold(c Command) Result {
	idemKey := ""
	if c.IdemKey != "" {
		// Scope keys to the patient so two patients can't collide.
		idemKey = c.Patient + "\x00" + c.IdemKey
		if rec, ok := f.idem[idemKey]; ok {
			f.stats.Replays++
			return replayed(rec.res) // a retry: return the first answer, do nothing again
		}
	}
	res := f.doHold(c)
	if res.Code == OK {
		f.stats.HoldsGranted++
	} else {
		f.stats.HoldsRejected++
	}
	if idemKey != "" {
		f.idem[idemKey] = idemRecord{res: res}
		f.idemQ = append(f.idemQ, idemExpiry{key: idemKey, at: f.now.Add(IdemTTL)})
	}
	return res
}

// replayed marks a stored hold answer as a replay (slotstore.Hold.Replayed).
func replayed(r Result) Result {
	if r.Code == OK {
		r.Hold.Replayed = true
	}
	return r
}

func (f *FSM) doHold(c Command) Result {
	k := key(c.Clinic, c.ID)
	if p, ok := f.pools[k]; ok {
		return f.holdDose(p, k, c)
	}
	s, ok := f.slots[k]
	if !ok {
		return Result{Code: CodeNotFound}
	}
	f.expireSlot(k, s)
	if s.Status != slotstore.StatusOpen {
		return Result{Code: CodeSlotTaken}
	}
	if f.hasLiveHold(c.Patient) {
		return Result{Code: CodePatientHasHold}
	}
	exp := f.now.Add(slotstore.HoldDuration)
	s.Status, s.HeldBy, s.HoldUntil = slotstore.StatusHeld, c.Patient, exp
	f.active[c.Patient] = activeHold{key: k, expires: exp}
	return Result{Hold: slotstore.Hold{ClinicID: c.Clinic, SlotID: c.ID, PatientID: c.Patient, ExpiresAt: exp}}
}

func (f *FSM) holdDose(p *pool, k string, c Command) Result {
	f.expireDoses(k, p)
	if _, ok := p.holds[c.Patient]; ok {
		return Result{Code: CodePatientHasHold} // already holds or booked a dose from this pool
	}
	if f.hasLiveHold(c.Patient) {
		return Result{Code: CodePatientHasHold}
	}
	if p.remaining == 0 {
		return Result{Code: CodeSlotTaken} // sold out
	}
	exp := f.now.Add(slotstore.HoldDuration)
	p.remaining--
	p.holds[c.Patient] = doseHold{expires: exp}
	p.expiryQ = append(p.expiryQ, doseExpiry{patient: c.Patient, expires: exp})
	f.active[c.Patient] = activeHold{key: k, expires: exp}
	return Result{Hold: slotstore.Hold{ClinicID: c.Clinic, SlotID: c.ID, PatientID: c.Patient, ExpiresAt: exp}}
}

// hasLiveHold reports whether the patient has an unconfirmed, unexpired hold
// (one active hold per patient stops bots from hoarding slots).
func (f *FSM) hasLiveHold(patient string) bool {
	if f.policy&PolicyOneHoldPerPatient == 0 {
		return false
	}
	a, ok := f.active[patient]
	if !ok {
		return false
	}
	if !f.now.Before(a.expires) {
		delete(f.active, patient)
		return false
	}
	return true
}

// ---------------------------------------------------------------- confirm / release

func (f *FSM) confirm(c Command) Result {
	k := key(c.Clinic, c.ID)
	if p, ok := f.pools[k]; ok {
		f.expireDoses(k, p)
		h, ok := p.holds[c.Patient]
		switch {
		case ok && h.booked && receiptMatches(c, h.expires):
			return Result{} // retry of a confirm that already succeeded
		case ok && !h.booked && receiptMatches(c, h.expires) && f.now.Before(h.expires):
			p.holds[c.Patient] = doseHold{expires: h.expires, booked: true}
			f.clearActive(c.Patient, k)
			f.stats.Confirms++
			return Result{}
		}
		return Result{Code: CodeHoldExpired}
	}
	s, ok := f.slots[k]
	if !ok {
		return Result{Code: CodeHoldExpired} // interface: Confirm/Release return nil or ErrHoldExpired
	}
	switch {
	case s.Status == slotstore.StatusBooked && s.HeldBy == c.Patient && receiptMatches(c, s.bookedHold):
		return Result{} // retry of a confirm that already succeeded
	case s.Status == slotstore.StatusHeld && s.HeldBy == c.Patient &&
		receiptMatches(c, s.HoldUntil) && f.now.Before(s.HoldUntil):
		// The ExpiresAt match is a fencing check: a receipt from an OLDER hold
		// by the same patient on the same slot cannot confirm the newer one.
		s.Status, s.bookedHold, s.HoldUntil = slotstore.StatusBooked, s.HoldUntil, time.Time{}
		f.clearActive(c.Patient, k)
		f.stats.Confirms++
		return Result{}
	}
	f.expireSlot(k, s)
	return Result{Code: CodeHoldExpired}
}

func (f *FSM) release(c Command) Result {
	k := key(c.Clinic, c.ID)
	if p, ok := f.pools[k]; ok {
		f.expireDoses(k, p)
		h, ok := p.holds[c.Patient]
		if ok && !h.booked && receiptMatches(c, h.expires) && f.now.Before(h.expires) {
			delete(p.holds, c.Patient)
			p.remaining++
			f.clearActive(c.Patient, k)
			f.stats.Releases++
			return Result{}
		}
		return Result{Code: CodeHoldExpired}
	}
	s, ok := f.slots[k]
	if !ok {
		return Result{Code: CodeHoldExpired} // interface: Confirm/Release return nil or ErrHoldExpired
	}
	if s.Status == slotstore.StatusHeld && s.HeldBy == c.Patient &&
		receiptMatches(c, s.HoldUntil) && f.now.Before(s.HoldUntil) {
		s.Status, s.HeldBy, s.HoldUntil = slotstore.StatusOpen, "", time.Time{}
		f.clearActive(c.Patient, k)
		f.stats.Releases++
		return Result{}
	}
	f.expireSlot(k, s)
	return Result{Code: CodeHoldExpired}
}

// receiptMatches is the fencing check: a receipt that carries ExpiresAt must
// name exactly this hold. Receipts without it (the booking API does not require
// clients to send it back) match any hold of the same patient.
func receiptMatches(c Command, holdExpires time.Time) bool {
	return c.Expires.IsZero() || holdExpires.Equal(c.Expires)
}

func (f *FSM) clearActive(patient, k string) {
	if a, ok := f.active[patient]; ok && a.key == k {
		delete(f.active, patient)
	}
}

// ---------------------------------------------------------------- expiry

// expireSlot reopens a slot whose hold ran out. Expiry is lazy: it happens
// when the slot is next touched, using the entry's timestamp, so every node
// expires it at the same point in the log.
func (f *FSM) expireSlot(k string, s *slot) {
	if s.Status == slotstore.StatusHeld && !f.now.Before(s.HoldUntil) {
		f.clearActive(s.HeldBy, k)
		s.Status, s.HeldBy, s.HoldUntil = slotstore.StatusOpen, "", time.Time{}
		f.stats.Expired++
	}
}

// expireDoses returns doses whose holds ran out to the pool.
func (f *FSM) expireDoses(k string, p *pool) {
	for len(p.expiryQ) > 0 && !f.now.Before(p.expiryQ[0].expires) {
		e := p.expiryQ[0]
		p.expiryQ = p.expiryQ[1:]
		if h, ok := p.holds[e.patient]; ok && !h.booked && h.expires.Equal(e.expires) {
			delete(p.holds, e.patient)
			p.remaining++
			f.clearActive(e.patient, k)
			f.stats.Expired++
		}
	}
}

func (f *FSM) gcIdem() {
	i := 0
	for ; i < len(f.idemQ) && !f.now.Before(f.idemQ[i].at); i++ {
		delete(f.idem, f.idemQ[i].key)
	}
	f.idemQ = f.idemQ[i:]
}

// ---------------------------------------------------------------- reads

// Applied returns the index of the last applied log entry.
func (f *FSM) Applied() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied
}

// Now returns the effective time of the last applied entry.
func (f *FSM) Now() time.Time {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.now
}

// WaitApplied blocks until index has been applied.
func (f *FSM) WaitApplied(ctx context.Context, index uint64) error {
	for {
		f.mu.RLock()
		done, ch := f.applied >= index, f.notify
		f.mu.RUnlock()
		if done {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ListOpen returns the open slots (and pools with doses left) of one
// appointment type at a clinic, as of time now.
//
// Answers are cached per clinic and type. A cached answer is reused while
// nothing in the clinic has changed (its version) and no hold in it has run
// out since it was computed (validUntil): exactly when a fresh scan would
// return the same list. In a surge most reads hit the cache, so listing a
// big clinic costs a map lookup instead of a scan and a sort.
//
// The returned slice is shared with the cache: callers must not modify it.
func (f *FSM) ListOpen(clinic, apptType string, now time.Time) []slotstore.Slot {
	f.mu.RLock()
	defer f.mu.RUnlock()
	ck := clinic + "\x00" + apptType
	ver := f.clinicVer[clinic]
	f.listMu.Lock()
	e, ok := f.lists[ck]
	f.listMu.Unlock()
	if ok && e.ver == ver && !now.Before(e.at) && now.Before(e.validUntil) {
		return e.out
	}
	out, validUntil := f.scanOpen(clinic, apptType, now)
	f.listMu.Lock()
	f.lists[ck] = listEntry{ver: ver, at: now, validUntil: validUntil, out: out}
	f.listMu.Unlock()
	return out
}

// farFuture marks a list that no expiry can change.
var farFuture = time.Unix(1<<62, 0)

// scanOpen computes ListOpen from scratch. It also returns the first time
// after now at which a hold in the clinic expires (when the list can change
// without any command being applied). Caller holds f.mu.
func (f *FSM) scanOpen(clinic, apptType string, now time.Time) ([]slotstore.Slot, time.Time) {
	validUntil := farFuture
	out := []slotstore.Slot{} // never nil, so the API returns [] like the other stores
	for _, k := range f.byClinic[clinic] {
		if s, ok := f.slots[k]; ok {
			if s.Type != apptType {
				continue
			}
			if s.Status == slotstore.StatusOpen || (s.Status == slotstore.StatusHeld && !now.Before(s.HoldUntil)) {
				out = append(out, slotstore.Slot{ClinicID: s.ClinicID, SlotID: s.SlotID, Type: s.Type,
					Start: s.Start, Status: slotstore.StatusOpen})
			} else if s.Status == slotstore.StatusHeld && s.HoldUntil.Before(validUntil) {
				validUntil = s.HoldUntil
			}
			continue
		}
		if p, ok := f.pools[k]; ok && p.typ == apptType {
			if f.dosesAvailable(p, now) > 0 {
				out = append(out, slotstore.Slot{ClinicID: p.clinic, SlotID: p.id, Type: p.typ,
					Start: p.start, Status: slotstore.StatusOpen})
			}
			for _, q := range p.expiryQ { // FIFO by expiry: the first one after now is the next change
				if now.Before(q.expires) {
					if q.expires.Before(validUntil) {
						validUntil = q.expires
					}
					break
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Start.Equal(out[j].Start) {
			return out[i].Start.Before(out[j].Start)
		}
		return out[i].SlotID < out[j].SlotID
	})
	return out, validUntil
}

// dosesAvailable counts remaining doses plus holds that have expired by now
// but have not been swept yet (reads never modify state).
func (f *FSM) dosesAvailable(p *pool, now time.Time) uint32 {
	n := p.remaining
	for _, e := range p.expiryQ {
		if now.Before(e.expires) {
			break
		}
		if h, ok := p.holds[e.patient]; ok && !h.booked && h.expires.Equal(e.expires) {
			n++
		}
	}
	return n
}

// Stats returns a copy of the counters.
func (f *FSM) Stats() Stats {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.stats
}

// ---------------------------------------------------------------- export & invariants

// SlotDump and PoolDump are the exported final state, read by the
// correctness check script after every experiment run.
type SlotDump struct {
	Clinic, ID, Type, Status, HeldBy string
	HoldUntil                        time.Time `json:",omitempty"`
}

type PoolDump struct {
	Clinic, ID, Type       string
	Total, Remaining       uint32
	HeldDoses, BookedDoses uint32
	BookedBy               []string
}

type Dump struct {
	AppliedIndex uint64
	Now          time.Time
	Slots        []SlotDump
	Pools        []PoolDump
	Policy       uint32
	ActiveHolds  int
	IdemRecords  int
	Stats        Stats
	// EscrowInTransit: doses debited from this group's escrow shares and not
	// yet settled (they are on their way to another group's share).
	EscrowInTransit uint32 `json:",omitempty"`
}

// Export returns the full state in a stable order (identical on every node
// that has applied the same entries).
func (f *FSM) Export() Dump {
	f.mu.RLock()
	defer f.mu.RUnlock()
	d := Dump{AppliedIndex: f.applied, Now: f.now, Policy: f.policy, ActiveHolds: len(f.active), IdemRecords: len(f.idem), Stats: f.stats}
	for _, t := range f.outgoing {
		d.EscrowInTransit += t.Doses
	}
	for _, s := range f.slots {
		d.Slots = append(d.Slots, SlotDump{Clinic: s.ClinicID, ID: s.SlotID, Type: s.Type,
			Status: string(s.Status), HeldBy: s.HeldBy, HoldUntil: s.HoldUntil})
	}
	sort.Slice(d.Slots, func(i, j int) bool {
		return key(d.Slots[i].Clinic, d.Slots[i].ID) < key(d.Slots[j].Clinic, d.Slots[j].ID)
	})
	for _, p := range f.pools {
		pd := PoolDump{Clinic: p.clinic, ID: p.id, Type: p.typ, Total: p.total, Remaining: p.remaining}
		for patient, h := range p.holds {
			if h.booked {
				pd.BookedDoses++
				pd.BookedBy = append(pd.BookedBy, patient)
			} else {
				pd.HeldDoses++
			}
		}
		sort.Strings(pd.BookedBy)
		d.Pools = append(d.Pools, pd)
	}
	sort.Slice(d.Pools, func(i, j int) bool {
		return key(d.Pools[i].Clinic, d.Pools[i].ID) < key(d.Pools[j].Clinic, d.Pools[j].ID)
	})
	return d
}

// CheckInvariants verifies the properties the experiments must never break.
// It returns the first violation found, or nil.
func (f *FSM) CheckInvariants() error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for k, s := range f.slots {
		if s.Status != slotstore.StatusOpen && s.HeldBy == "" {
			return fmt.Errorf("slot %s is %s but has no patient", k, s.Status)
		}
	}
	for k, p := range f.pools {
		var held, booked uint32
		for _, h := range p.holds {
			if h.booked {
				booked++
			} else {
				held++
			}
		}
		if p.remaining+held+booked != p.total {
			return fmt.Errorf("pool %s OVERSOLD/LEAKED: remaining %d + held %d + booked %d != total %d",
				k, p.remaining, held, booked, p.total)
		}
	}
	for patient, a := range f.active {
		if !f.now.Before(a.expires) {
			continue // expired, cleaned up lazily
		}
		if s, ok := f.slots[a.key]; ok && !(s.Status == slotstore.StatusHeld && s.HeldBy == patient) {
			return fmt.Errorf("patient %s has an active hold on %s, but the slot is %s by %q", patient, a.key, s.Status, s.HeldBy)
		}
	}
	return nil
}

// ---------------------------------------------------------------- fast path

// Precheck is the answer to a Hold computed from committed state, without
// changing anything.
type Precheck struct {
	// Decided means Result is final: the leader can answer without the log.
	Decided bool
	Result  Result
	// Replay means Result is a stored answer for this idempotency key.
	Replay bool
	// For a pool that is not decided: doses that committed state still has.
	Pool      bool
	Available uint32
}

// PrecheckHold answers a Hold from committed state when the answer cannot
// depend on anything still in flight. It runs the same checks, in the same
// order, as applying the Hold, so a fast answer is the answer the log would
// give. It never grants a hold: granting changes state and needs the log.
//
// now is the leader's clock. Holds that have expired by now count as gone.
func (f *FSM) PrecheckHold(c Command, now time.Time) Precheck {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.now.After(now) {
		// Same rule as the leader's timestamps: never judge expiry at a time
		// earlier than the state machine has already reached.
		now = f.now
	}
	if c.IdemKey != "" {
		if rec, ok := f.idem[c.Patient+"\x00"+c.IdemKey]; ok {
			return Precheck{Decided: true, Replay: true, Result: replayed(rec.res)}
		}
	}
	k := key(c.Clinic, c.ID)
	if p, ok := f.pools[k]; ok {
		if h, ok := p.holds[c.Patient]; ok && (h.booked || now.Before(h.expires)) {
			return Precheck{Decided: true, Result: Result{Code: CodePatientHasHold}}
		}
		if f.liveHoldAt(c.Patient, now) {
			return Precheck{Decided: true, Result: Result{Code: CodePatientHasHold}}
		}
		avail := f.dosesAvailable(p, now)
		if avail == 0 {
			return Precheck{Decided: true, Result: Result{Code: CodeSlotTaken}}
		}
		return Precheck{Pool: true, Available: avail}
	}
	s, ok := f.slots[k]
	if !ok {
		return Precheck{Decided: true, Result: Result{Code: CodeNotFound}}
	}
	if s.Status == slotstore.StatusBooked || (s.Status == slotstore.StatusHeld && now.Before(s.HoldUntil)) {
		return Precheck{Decided: true, Result: Result{Code: CodeSlotTaken}}
	}
	if f.liveHoldAt(c.Patient, now) {
		return Precheck{Decided: true, Result: Result{Code: CodePatientHasHold}}
	}
	return Precheck{}
}

// liveHoldAt is hasLiveHold for reads: it does not clean up expired records.
func (f *FSM) liveHoldAt(patient string, now time.Time) bool {
	if f.policy&PolicyOneHoldPerPatient == 0 {
		return false
	}
	a, ok := f.active[patient]
	return ok && now.Before(a.expires)
}
