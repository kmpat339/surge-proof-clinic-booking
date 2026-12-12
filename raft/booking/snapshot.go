package booking

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Snapshots: the whole state machine in one compact binary blob, so Raft can
// delete the log before it (raft/core Compact) and send it to a follower that
// fell too far behind (InstallSnapshot).
//
// The encoding is deterministic: two nodes that applied the same entries
// produce byte-identical snapshots. Clinics are written in sorted order and
// each clinic's slots in seed order (which ListOpen relies on), patients in
// sorted order, and idempotency records in expiry order (the order they are
// garbage-collected in). Idempotency records are part of the state: a
// retried request must get its original answer even from a node that started
// from a snapshot.

// Version 2 added the escrow transfer records; version 1 snapshots (no
// escrow) are still read.
const snapVersion = 2

const (
	itemSlot = 1
	itemPool = 2
)

// Snapshot encodes the full state. It returns the index of the last applied
// entry, which the snapshot reflects.
func (f *FSM) Snapshot() (index uint64, data []byte) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	w := writer{b: make([]byte, 0, 64+len(f.slots)*64+len(f.idem)*96)}
	w.u8(snapVersion)
	w.u64(f.applied)
	w.time(f.now)
	w.u32(f.policy)
	s := f.stats
	for _, v := range []uint64{s.HoldsGranted, s.HoldsRejected, s.Confirms, s.Releases, s.Expired, s.Replays} {
		w.u64(v)
	}

	clinics := make([]string, 0, len(f.byClinic))
	for c := range f.byClinic {
		clinics = append(clinics, c)
	}
	sort.Strings(clinics)
	w.uvarint(uint64(len(clinics)))
	for _, c := range clinics {
		keys := f.byClinic[c]
		w.str(c)
		w.uvarint(uint64(len(keys)))
		for _, k := range keys {
			if sl, ok := f.slots[k]; ok {
				w.u8(itemSlot)
				w.str(sl.SlotID)
				w.str(sl.Type)
				w.time(sl.Start)
				w.str(string(sl.Status))
				w.str(sl.HeldBy)
				w.time(sl.HoldUntil)
				w.time(sl.bookedHold)
				continue
			}
			p := f.pools[k]
			w.u8(itemPool)
			w.str(p.id)
			w.str(p.typ)
			w.time(p.start)
			w.u32(p.total)
			w.u32(p.remaining)
			patients := make([]string, 0, len(p.holds))
			for pt := range p.holds {
				patients = append(patients, pt)
			}
			sort.Strings(patients)
			w.uvarint(uint64(len(patients)))
			for _, pt := range patients {
				h := p.holds[pt]
				w.str(pt)
				w.time(h.expires)
				w.boolean(h.booked)
			}
			w.uvarint(uint64(len(p.expiryQ)))
			for _, e := range p.expiryQ {
				w.str(e.patient)
				w.time(e.expires)
			}
		}
	}

	patients := make([]string, 0, len(f.active))
	for pt := range f.active {
		patients = append(patients, pt)
	}
	sort.Strings(patients)
	w.uvarint(uint64(len(patients)))
	for _, pt := range patients {
		a := f.active[pt]
		w.str(pt)
		w.str(a.key)
		w.time(a.expires)
	}

	w.uvarint(uint64(len(f.idemQ)))
	for _, q := range f.idemQ {
		rec := f.idem[q.key]
		w.str(q.key)
		w.time(q.at)
		w.u8(uint8(rec.res.Code))
		w.str(rec.res.Hold.ClinicID)
		w.str(rec.res.Hold.SlotID)
		w.str(rec.res.Hold.PatientID)
		w.time(rec.res.Hold.ExpiresAt)
	}

	ids := make([]string, 0, len(f.outgoing))
	for id := range f.outgoing {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	w.uvarint(uint64(len(ids)))
	for _, id := range ids {
		t := f.outgoing[id]
		w.str(t.ID)
		w.str(t.Clinic)
		w.str(t.Pool)
		w.u32(t.Doses)
		w.uvarint(uint64(t.Target))
	}
	ids = ids[:0]
	for id := range f.credited {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	w.uvarint(uint64(len(ids)))
	for _, id := range ids {
		w.str(id)
	}
	return f.applied, w.b
}

// Restore replaces the whole state with a snapshot taken at index.
func (f *FSM) Restore(index uint64, data []byte) error {
	r := reader{b: data}
	v := r.u8()
	if v != 1 && v != snapVersion {
		return fmt.Errorf("booking: unknown snapshot version %d", v)
	}
	g := NewFSM()
	g.applied = r.u64()
	g.now = r.time()
	g.policy = r.u32()
	st := []*uint64{&g.stats.HoldsGranted, &g.stats.HoldsRejected, &g.stats.Confirms, &g.stats.Releases, &g.stats.Expired, &g.stats.Replays}
	for _, p := range st {
		*p = r.u64()
	}

	nClinics := r.count()
	for i := uint64(0); i < nClinics && r.err == nil; i++ {
		c := r.str()
		nKeys := r.count()
		keys := make([]string, 0, nKeys)
		for j := uint64(0); j < nKeys && r.err == nil; j++ {
			switch r.u8() {
			case itemSlot:
				sl := &slot{Slot: slotstore.Slot{ClinicID: c, SlotID: r.str(), Type: r.str(), Start: r.time()}}
				sl.Status = slotstore.Status(r.str())
				sl.HeldBy = r.str()
				sl.HoldUntil = r.time()
				sl.bookedHold = r.time()
				k := key(c, sl.SlotID)
				g.slots[k] = sl
				keys = append(keys, k)
			case itemPool:
				p := &pool{clinic: c, id: r.str(), typ: r.str(), start: r.time(), total: r.u32(), remaining: r.u32(),
					holds: map[string]doseHold{}}
				nHolds := r.count()
				for h := uint64(0); h < nHolds && r.err == nil; h++ {
					pt := r.str()
					p.holds[pt] = doseHold{expires: r.time(), booked: r.u8() == 1}
				}
				nQ := r.count()
				p.expiryQ = make([]doseExpiry, 0, nQ)
				for q := uint64(0); q < nQ && r.err == nil; q++ {
					p.expiryQ = append(p.expiryQ, doseExpiry{patient: r.str(), expires: r.time()})
				}
				k := key(c, p.id)
				g.pools[k] = p
				keys = append(keys, k)
			default:
				if r.err == nil {
					r.err = errors.New("booking: bad item in snapshot")
				}
			}
		}
		g.byClinic[c] = keys
	}

	nActive := r.count()
	for i := uint64(0); i < nActive && r.err == nil; i++ {
		pt := r.str()
		g.active[pt] = activeHold{key: r.str(), expires: r.time()}
	}

	nIdem := r.count()
	g.idemQ = make([]idemExpiry, 0, nIdem)
	for i := uint64(0); i < nIdem && r.err == nil; i++ {
		k := r.str()
		at := r.time()
		res := Result{Code: Code(r.u8())}
		res.Hold = slotstore.Hold{ClinicID: r.str(), SlotID: r.str(), PatientID: r.str(), ExpiresAt: r.time()}
		g.idem[k] = idemRecord{res: res}
		g.idemQ = append(g.idemQ, idemExpiry{key: k, at: at})
	}
	if v >= 2 {
		nOut := r.count()
		for i := uint64(0); i < nOut && r.err == nil; i++ {
			t := Transfer{ID: r.str(), Clinic: r.str(), Pool: r.str(), Doses: r.u32(), Target: int(r.uvarint())}
			g.outgoing[t.ID] = t
		}
		nCred := r.count()
		for i := uint64(0); i < nCred && r.err == nil; i++ {
			g.credited[r.str()] = true
		}
	}
	if r.err != nil {
		return fmt.Errorf("booking: corrupt snapshot: %w", r.err)
	}
	if len(r.b) != 0 {
		return fmt.Errorf("booking: %d unexpected bytes at the end of the snapshot", len(r.b))
	}
	if g.applied != index {
		return fmt.Errorf("booking: snapshot says index %d, Raft says %d", g.applied, index)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.slots, f.pools, f.byClinic, f.active = g.slots, g.pools, g.byClinic, g.active
	f.idem, f.idemQ, f.now, f.policy, f.stats = g.idem, g.idemQ, g.now, g.policy, g.stats
	f.outgoing, f.credited = g.outgoing, g.credited
	f.applied = g.applied
	// The cache's clinic versions restart with the new state; drop it all.
	f.clinicVer = map[string]uint64{}
	f.listMu.Lock()
	f.lists = map[string]listEntry{}
	f.listMu.Unlock()
	close(f.notify)
	f.notify = make(chan struct{})
	return nil
}

// restoreEntry handles an EntrySnapshot delivered by Raft (see Apply).
func (f *FSM) restoreEntry(e core.Entry) error {
	if err := f.Restore(e.Index, e.Data); err != nil {
		return fmt.Errorf("booking: snapshot at %d: %w", e.Index, err)
	}
	return nil
}

// writer appends the snapshot encoding (same primitives as the batch codec).
type writer struct{ b []byte }

func (w *writer) u8(v uint8)       { w.b = append(w.b, v) }
func (w *writer) u32(v uint32)     { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *writer) u64(v uint64)     { w.b = binary.BigEndian.AppendUint64(w.b, v) }
func (w *writer) uvarint(v uint64) { w.b = binary.AppendUvarint(w.b, v) }
func (w *writer) str(s string)     { w.b = appendStr(w.b, s) }
func (w *writer) time(t time.Time) { w.u64(uint64(unixNano(t))) }
func (w *writer) boolean(v bool) {
	if v {
		w.u8(1)
	} else {
		w.u8(0)
	}
}

func (r *reader) time() time.Time { return fromUnixNano(int64(r.u64())) }

// count reads a length and rejects one that cannot fit in what is left
// (every item takes at least one byte), so a corrupt length cannot make
// Restore allocate gigabytes.
func (r *reader) count() uint64 {
	n := r.uvarint()
	if r.err == nil && n > uint64(len(r.b)) {
		r.err = errShort
		return 0
	}
	return n
}
