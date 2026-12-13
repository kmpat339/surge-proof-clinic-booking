package booking

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

var t0 = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// harness applies batches to an FSM as if they were committed log entries.
type harness struct {
	t   *testing.T
	f   *FSM
	idx uint64
}

func newHarness(t *testing.T) *harness { return &harness{t: t, f: NewFSM()} }

func (h *harness) apply(stamp time.Time, cmds ...Command) []Result {
	h.t.Helper()
	h.idx++
	outs, err := h.f.Apply(core.Entry{Index: h.idx, Type: core.EntryNormal, Data: EncodeBatch(Batch{Stamp: stamp, Cmds: cmds})})
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.f.CheckInvariants(); err != nil {
		h.t.Fatalf("invariant broken after entry %d: %v", h.idx, err)
	}
	res := make([]Result, len(outs))
	for i, o := range outs {
		res[i] = o.Result
	}
	return res
}

func (h *harness) one(stamp time.Time, c Command) Result { return h.apply(stamp, c)[0] }

func seedSlot(clinic, id string) Command {
	return Command{Type: CmdSeedSlot, Clinic: clinic, ID: id, ApptTyp: "covid", Start: t0.Add(24 * time.Hour)}
}

func hold(clinic, id, patient, key string) Command {
	return Command{Type: CmdHold, Clinic: clinic, ID: id, Patient: patient, IdemKey: key}
}

func confirm(h slotstore.Hold) Command {
	return Command{Type: CmdConfirm, Clinic: h.ClinicID, ID: h.SlotID, Patient: h.PatientID, Expires: h.ExpiresAt}
}

func release(h slotstore.Hold) Command {
	return Command{Type: CmdRelease, Clinic: h.ClinicID, ID: h.SlotID, Patient: h.PatientID, Expires: h.ExpiresAt}
}

func TestBatchCodecRoundTrip(t *testing.T) {
	b := Batch{Stamp: t0, Cmds: []Command{
		{Type: CmdHold, ReqID: 42, Clinic: "c1", ID: "s1", Patient: "p1", IdemKey: "k1"},
		{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "flu", Start: t0, Total: 500},
		{Type: CmdConfirm, Clinic: "c1", ID: "s1", Patient: "p1", Expires: t0.Add(5 * time.Minute)},
	}}
	p := EncodeBatch(b)
	got, err := DecodeBatch(p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, b) {
		t.Fatalf("round trip:\n got %+v\nwant %+v", got, b)
	}
	for cut := 0; cut < len(p); cut++ {
		if _, err := DecodeBatch(p[:cut]); err == nil {
			t.Fatalf("decoding %d of %d bytes should fail", cut, len(p))
		}
	}
}

// 100 patients race for one slot inside one log entry: exactly one wins.
func TestHoldRaceOneWinner(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "10:30"))
	var cmds []Command
	for i := 0; i < 100; i++ {
		cmds = append(cmds, hold("c1", "10:30", fmt.Sprintf("p%d", i), fmt.Sprintf("k%d", i)))
	}
	winners, taken := 0, 0
	for _, r := range h.apply(t0, cmds...) {
		switch r.Code {
		case OK:
			winners++
		case CodeSlotTaken:
			taken++
		default:
			t.Fatalf("unexpected code %d", r.Code)
		}
	}
	if winners != 1 || taken != 99 {
		t.Fatalf("winners=%d taken=%d, want 1 and 99", winners, taken)
	}
}

// Expiry is decided by the entry's timestamp, and an old receipt cannot
// confirm a newer hold (fencing).
func TestHoldExpiryAndFencing(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s"))
	a := h.one(t0, hold("c1", "s", "alice", "a1"))
	if a.Code != OK || !a.Hold.ExpiresAt.Equal(t0.Add(slotstore.HoldDuration)) {
		t.Fatalf("alice hold: %+v", a)
	}
	if r := h.one(t0.Add(4*time.Minute), hold("c1", "s", "bob", "b1")); r.Code != CodeSlotTaken {
		t.Fatalf("bob got a live hold: %+v", r)
	}
	if r := h.one(t0.Add(slotstore.HoldDuration), confirm(a.Hold)); r.Code != CodeHoldExpired {
		t.Fatalf("alice confirmed exactly at expiry: %+v", r)
	}
	b := h.one(t0.Add(slotstore.HoldDuration), hold("c1", "s", "bob", "b2"))
	if b.Code != OK {
		t.Fatalf("bob could not take an expired hold: %+v", b)
	}
	if r := h.one(t0.Add(6*time.Minute), confirm(a.Hold)); r.Code != CodeHoldExpired {
		t.Fatalf("alice's old receipt confirmed bob's hold: %+v", r)
	}
	if r := h.one(t0.Add(6*time.Minute), confirm(b.Hold)); r.Code != OK {
		t.Fatalf("bob confirm: %+v", r)
	}
}

// Alice holds, her hold expires, she holds again. A receipt from her FIRST
// hold must not confirm her second one (same slot, same patient).
func TestStaleReceiptSamePatient(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s"))
	first := h.one(t0, hold("c1", "s", "alice", "a1")).Hold
	second := h.one(t0.Add(10*time.Minute), hold("c1", "s", "alice", "a2"))
	if second.Code != OK {
		t.Fatalf("second hold: %+v", second)
	}
	if r := h.one(t0.Add(11*time.Minute), confirm(first)); r.Code != CodeHoldExpired {
		t.Fatalf("stale receipt confirmed the new hold: %+v", r)
	}
}

func TestIdempotentRetry(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s1"))
	h.one(t0, seedSlot("c1", "s2"))
	first := h.one(t0, hold("c1", "s1", "alice", "k"))
	// The client timed out and retries with the same key, even after confirming.
	h.one(t0.Add(time.Minute), confirm(first.Hold))
	again := h.one(t0.Add(2*time.Minute), hold("c1", "s1", "alice", "k"))
	if first.Hold.Replayed || !again.Hold.Replayed {
		t.Fatalf("Replayed: first %v, retry %v", first.Hold.Replayed, again.Hold.Replayed)
	}
	again.Hold.Replayed = false
	if !reflect.DeepEqual(again, first) {
		t.Fatalf("retry got %+v, first answer was %+v", again, first)
	}
	if h.f.Stats().Replays != 1 || h.f.Stats().HoldsGranted != 1 {
		t.Fatalf("stats: %+v", h.f.Stats())
	}
	// A rejected request is also remembered: retrying it gives the same rejection.
	rej := h.one(t0.Add(3*time.Minute), hold("c1", "s1", "bob", "kb"))
	h.one(t0.Add(3*time.Minute), seedSlot("c9", "unused"))
	if r := h.one(t0.Add(4*time.Minute), hold("c1", "s1", "bob", "kb")); r != rej {
		t.Fatalf("rejected retry changed answer: %+v vs %+v", r, rej)
	}
	// After IdemTTL the key is forgotten.
	h.one(t0.Add(IdemTTL+5*time.Minute), seedSlot("c9", "tick"))
	if h.f.Export().IdemRecords != 0 {
		t.Fatalf("idempotency records not garbage collected: %d", h.f.Export().IdemRecords)
	}
}

func TestOneActiveHoldPerPatient(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s1"))
	h.one(t0, seedSlot("c1", "s2"))
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 10})
	a := h.one(t0, hold("c1", "s1", "alice", "1"))
	if r := h.one(t0, hold("c1", "s2", "alice", "2")); r.Code != CodePatientHasHold {
		t.Fatalf("second slot hold: %+v", r)
	}
	if r := h.one(t0, hold("c1", "pool", "alice", "3")); r.Code != CodePatientHasHold {
		t.Fatalf("dose hold while holding a slot: %+v", r)
	}
	h.one(t0.Add(time.Minute), confirm(a.Hold))
	if r := h.one(t0.Add(time.Minute), hold("c1", "s2", "alice", "4")); r.Code != OK {
		t.Fatalf("hold after confirming the first: %+v", r)
	}
	// After that hold expires she may hold again.
	if r := h.one(t0.Add(7*time.Minute), hold("c1", "pool", "alice", "5")); r.Code != OK {
		t.Fatalf("hold after expiry: %+v", r)
	}
}

func TestConfirmAndReleaseRetrySafe(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s"))
	a := h.one(t0, hold("c1", "s", "alice", "1")).Hold
	for i := 0; i < 2; i++ {
		if r := h.one(t0.Add(time.Minute), confirm(a)); r.Code != OK {
			t.Fatalf("confirm #%d: %+v", i+1, r)
		}
	}
	if r := h.one(t0.Add(time.Minute), release(a)); r.Code != CodeHoldExpired {
		t.Fatalf("release after booking: %+v", r)
	}
}

func TestDosePoolBasics(t *testing.T) {
	h := newHarness(t)
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 2})
	a := h.one(t0, hold("c1", "pool", "a", "1"))
	b := h.one(t0, hold("c1", "pool", "b", "1"))
	if a.Code != OK || b.Code != OK {
		t.Fatalf("holds: %+v %+v", a, b)
	}
	if r := h.one(t0, hold("c1", "pool", "c", "1")); r.Code != CodeSlotTaken {
		t.Fatalf("sold-out pool gave a dose: %+v", r)
	}
	h.one(t0, release(b.Hold))
	if r := h.one(t0, hold("c1", "pool", "c", "2")); r.Code != OK {
		t.Fatalf("released dose not reusable: %+v", r)
	}
	h.one(t0.Add(time.Minute), confirm(a.Hold))
	// c's hold expires: its dose goes back.
	if r := h.one(t0.Add(6*time.Minute), hold("c1", "pool", "d", "1")); r.Code != OK {
		t.Fatalf("expired dose not returned: %+v", r)
	}
	d := h.f.Export().Pools[0]
	if d.Remaining != 0 || d.BookedDoses != 1 || d.HeldDoses != 1 {
		t.Fatalf("pool state: %+v", d)
	}
}

// Thousands of random holds, confirms, releases and expiries on a small pool:
// CheckInvariants (run after every entry by the harness) must never fail, so
// the pool can never be oversold or leak doses.
func TestDosePoolNeverOversellsRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	h := newHarness(t)
	const doses = 50
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: doses})
	now := t0
	var receipts []slotstore.Hold
	for i := 0; i < 3000; i++ {
		now = now.Add(time.Duration(rng.Intn(20)) * time.Second)
		var cmds []Command
		for j := 0; j < 1+rng.Intn(20); j++ {
			switch {
			case rng.Intn(3) > 0 || len(receipts) == 0:
				p := fmt.Sprintf("p%d", rng.Intn(400))
				cmds = append(cmds, hold("c1", "pool", p, fmt.Sprintf("%s-%d", p, rng.Intn(3))))
			case rng.Intn(2) == 0:
				cmds = append(cmds, confirm(receipts[rng.Intn(len(receipts))]))
			default:
				cmds = append(cmds, release(receipts[rng.Intn(len(receipts))]))
			}
		}
		for _, r := range h.apply(now, cmds...) {
			if r.Code == OK && !r.Hold.ExpiresAt.IsZero() {
				receipts = append(receipts, r.Hold)
			}
		}
	}
	d := h.f.Export().Pools[0]
	if d.BookedDoses > doses {
		t.Fatalf("OVERSOLD: %d booked from %d doses", d.BookedDoses, doses)
	}
	t.Logf("final pool: %+v (stats %+v)", d, h.f.Stats())
}

// Two replicas applying the same log must end in exactly the same state, even
// when a new leader's clock is behind (stamps go backwards in the log).
func TestDeterministicReplicas(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var entries []core.Entry
	entries = append(entries, core.Entry{Index: 1, Data: EncodeBatch(Batch{Stamp: t0, Cmds: []Command{
		seedSlot("c1", "a"), seedSlot("c1", "b"), seedSlot("c2", "a"),
		{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 20},
	}})})
	stamp := t0
	for i := 2; i <= 500; i++ {
		// Mostly forward, sometimes backwards (leader change with a slower clock).
		stamp = stamp.Add(time.Duration(rng.Intn(90)-15) * time.Second)
		var cmds []Command
		for j := 0; j < 1+rng.Intn(10); j++ {
			ids := []string{"a", "b", "pool"}
			p := fmt.Sprintf("p%d", rng.Intn(30))
			c := hold([]string{"c1", "c2"}[rng.Intn(2)], ids[rng.Intn(3)], p, fmt.Sprint(rng.Intn(1000)))
			if rng.Intn(4) == 0 {
				c.Type = CmdConfirm
				c.Expires = stamp.Add(slotstore.HoldDuration - time.Duration(rng.Intn(3))*time.Second)
			}
			cmds = append(cmds, c)
		}
		entries = append(entries, core.Entry{Index: uint64(i), Data: EncodeBatch(Batch{Stamp: stamp, Cmds: cmds})})
	}
	a, b := NewFSM(), NewFSM()
	for _, e := range entries {
		ra, _ := a.Apply(e)
		rb, _ := b.Apply(e)
		if !reflect.DeepEqual(ra, rb) {
			t.Fatalf("replicas returned different results at entry %d", e.Index)
		}
	}
	if !reflect.DeepEqual(a.Export(), b.Export()) {
		t.Fatal("replicas diverged")
	}
	if a.Now().Before(stamp) && a.Now().Before(t0) {
		t.Fatal("state machine time went backwards")
	}
}

func TestListOpen(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "09:00"))
	h.one(t0, seedSlot("c1", "09:30"))
	h.one(t0, Command{Type: CmdSeedSlot, Clinic: "c1", ID: "10:00", ApptTyp: "checkup"})
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 1})
	a := h.one(t0, hold("c1", "09:00", "alice", "1"))
	h.one(t0, hold("c1", "pool", "bob", "1"))
	ids := func(now time.Time) []string {
		var out []string
		for _, s := range h.f.ListOpen("c1", "covid", now) {
			out = append(out, s.SlotID)
		}
		return out
	}
	if got := ids(t0); !reflect.DeepEqual(got, []string{"09:30"}) {
		t.Fatalf("open now = %v", got)
	}
	// Read at a later time: expired holds show as open without changing state.
	if got := ids(t0.Add(6 * time.Minute)); len(got) != 3 {
		t.Fatalf("open after expiry = %v", got)
	}
	h.one(t0.Add(time.Minute), confirm(a.Hold))
	if got := ids(t0.Add(6 * time.Minute)); len(got) != 2 {
		t.Fatalf("booked slot listed as open: %v", got)
	}
}

func TestCodesMapToSlotstoreErrors(t *testing.T) {
	cases := map[Code]error{
		CodeNotFound: slotstore.ErrNotFound, CodeSlotTaken: slotstore.ErrSlotTaken,
		CodeHoldExpired: slotstore.ErrHoldExpired, CodePatientHasHold: slotstore.ErrPatientHasHold,
	}
	for c, want := range cases {
		if !errors.Is(c.Err(), want) {
			t.Fatalf("code %d -> %v, want %v", c, c.Err(), want)
		}
	}
	if OK.Err() != nil {
		t.Fatal("OK should map to nil")
	}
}

// The one-hold rule is a replicated policy: turning it off (as E6 does to
// match the DynamoDB store) lets a patient hold several slots at once.
func TestPolicyOneHoldPerPatientOff(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s1"))
	h.one(t0, seedSlot("c1", "s2"))
	h.one(t0, Command{Type: CmdSetPolicy, Total: 0})
	if r := h.one(t0, hold("c1", "s1", "alice", "1")); r.Code != OK {
		t.Fatalf("first hold: %+v", r)
	}
	if r := h.one(t0, hold("c1", "s2", "alice", "2")); r.Code != OK {
		t.Fatalf("second hold with the rule off: %+v", r)
	}
	if got := h.f.Export().Policy; got != 0 {
		t.Fatalf("policy = %d", got)
	}
	h.one(t0, Command{Type: CmdSetPolicy, Total: DefaultPolicy})
	h.one(t0, seedSlot("c1", "s3"))
	if r := h.one(t0, hold("c1", "s3", "alice", "3")); r.Code != CodePatientHasHold {
		t.Fatalf("third hold with the rule back on: %+v", r)
	}
}

// The booking API may send a receipt without expires_at: it then matches any
// live hold of that patient. When expires_at IS sent, fencing still applies.
func TestReceiptWithoutExpires(t *testing.T) {
	h := newHarness(t)
	h.one(t0, seedSlot("c1", "s"))
	h.one(t0, Command{Type: CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 3})
	h.one(t0, Command{Type: CmdSetPolicy, Total: 0})
	a := h.one(t0, hold("c1", "s", "alice", "1")).Hold
	d := h.one(t0, hold("c1", "pool", "alice", "2")).Hold
	a.ExpiresAt, d.ExpiresAt = time.Time{}, time.Time{}
	if r := h.one(t0.Add(time.Minute), confirm(a)); r.Code != OK {
		t.Fatalf("slot confirm without expires_at: %+v", r)
	}
	if r := h.one(t0.Add(time.Minute), confirm(a)); r.Code != OK {
		t.Fatalf("slot confirm retry without expires_at: %+v", r)
	}
	if r := h.one(t0.Add(time.Minute), release(d)); r.Code != OK {
		t.Fatalf("dose release without expires_at: %+v", r)
	}
	stale := slotstore.Hold{ClinicID: "c1", SlotID: "s", PatientID: "alice", ExpiresAt: t0.Add(time.Hour)}
	if r := h.one(t0.Add(time.Minute), confirm(stale)); r.Code != CodeHoldExpired {
		t.Fatalf("receipt naming a different hold was accepted: %+v", r)
	}
}

// Same contract as the other stores: Confirm/Release on an unknown slot report
// ErrHoldExpired; ListOpen returns an empty (non-nil) list.
func TestUnknownSlotAndEmptyList(t *testing.T) {
	h := newHarness(t)
	ghost := slotstore.Hold{ClinicID: "c1", SlotID: "nope", PatientID: "alice"}
	if r := h.one(t0, confirm(ghost)); r.Code != CodeHoldExpired {
		t.Fatalf("confirm unknown slot: %+v", r)
	}
	if r := h.one(t0, release(ghost)); r.Code != CodeHoldExpired {
		t.Fatalf("release unknown slot: %+v", r)
	}
	if r := h.one(t0, hold("c1", "nope", "alice", "1")); r.Code != CodeNotFound {
		t.Fatalf("hold unknown slot: %+v", r)
	}
	if l := h.f.ListOpen("c1", "covid", t0); l == nil || len(l) != 0 {
		t.Fatalf("ListOpen on an empty clinic = %#v, want empty non-nil", l)
	}
}
