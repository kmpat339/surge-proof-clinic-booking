package memstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

const patients = 100 // how many patients race for the same slot

// oneSlot is the single popular slot everyone wants (E2's "1 popular slot" case).
var oneSlot = []slotstore.Slot{{
	ClinicID: "clinic-1",
	SlotID:   "2026-12-01T10:30",
	Type:     "covid-vaccine",
	Status:   slotstore.StatusOpen,
}}

// holdFunc is the Hold method of whichever store is being tested.
type holdFunc func(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error)

// race releases n patients at the same moment against one slot.
// Input: the store's Hold, number of patients. Output: how many got a hold.
func race(t *testing.T, hold holdFunc, n int) int {
	t.Helper()
	start := make(chan struct{}) // closed once to release every goroutine together
	var wg sync.WaitGroup
	var winners atomic.Int64

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // wait here until all patients are lined up
			_, err := hold(context.Background(), oneSlot[0].ClinicID, oneSlot[0].SlotID,
				fmt.Sprintf("patient-%d", i), fmt.Sprintf("key-%d", i))
			switch {
			case err == nil:
				winners.Add(1) // this patient was told "you got the slot"
			case !errors.Is(err, slotstore.ErrSlotTaken):
				t.Errorf("patient %d: unexpected error %v", i, err)
			}
		}(i)
	}

	close(start) // go!
	wg.Wait()
	return int(winners.Load())
}

// The naive store should tell many patients they got the same slot.
func TestNaiveHoldDoubleBooks(t *testing.T) {
	naive := NewNaive(oneSlot, time.Millisecond) // ~1 ms between read and write
	winners := race(t, naive.Hold, patients)
	t.Logf("naive: %d of %d patients were told they got the slot (%d double-bookings)",
		winners, patients, winners-1)
	if winners <= 1 {
		t.Errorf("expected the naive store to double-book, got %d winner(s)", winners)
	}
}

// The atomic store must give the slot to exactly one patient.
func TestAtomicHoldOneWinner(t *testing.T) {
	atomicStore := New(oneSlot) // the full store: check and write under one lock
	winners := race(t, atomicStore.Hold, patients)
	t.Logf("atomic: %d of %d patients were told they got the slot", winners, patients)
	if winners != 1 {
		t.Errorf("expected exactly 1 winner, got %d", winners)
	}
}

// expiredSlot is a slot patient-old held, but the hold ran out a minute ago.
func expiredSlot() []slotstore.Slot {
	s := oneSlot[0]
	s.Status = slotstore.StatusHeld
	s.HeldBy = "patient-old"
	s.HoldUntil = time.Now().Add(-time.Minute)
	return []slotstore.Slot{s}
}

// A slot whose hold expired can be held by someone new, and shows in ListOpen.
func TestExpiredHoldIsAvailable(t *testing.T) {
	st := New(expiredSlot())
	ctx := context.Background()

	open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine")
	if len(open) != 1 || open[0].Status != slotstore.StatusOpen {
		t.Fatalf("expected the expired slot listed as open, got %+v", open)
	}
	if _, err := st.Hold(ctx, "clinic-1", oneSlot[0].SlotID, "patient-new", "k1"); err != nil {
		t.Fatalf("expected hold on expired slot to work, got %v", err)
	}
	// and the old owner can't confirm their dead hold anymore
	old := slotstore.Hold{ClinicID: "clinic-1", SlotID: oneSlot[0].SlotID, PatientID: "patient-old"}
	if err := st.Confirm(ctx, old); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("expected ErrHoldExpired for old owner, got %v", err)
	}
}

// Retrying Hold with the same key returns the original receipt (no timer reset);
// a new key, or another patient with the same key, is rejected.
func TestHoldRetrySameKey(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()
	slot := oneSlot[0].SlotID

	first, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // so a reset timer would show a later expiry
	retry, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	if err != nil || retry.PatientID != "patient-1" || !retry.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("retry: expected the original receipt %+v (same expiry), got %+v, %v", first, retry, err)
	}
	if first.Replayed || !retry.Replayed {
		t.Fatalf("Replayed: first hold should be false, retry true; got %v and %v", first.Replayed, retry.Replayed)
	}
	if _, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-B"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("same patient, new key: expected ErrSlotTaken, got %v", err)
	}
	if _, err := st.Hold(ctx, "clinic-1", slot, "patient-2", "key-B"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("expected ErrSlotTaken for a different patient, got %v", err)
	}
	if _, err := st.Hold(ctx, "clinic-1", slot, "patient-2", "key-A"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("expected ErrSlotTaken for another patient reusing key-A, got %v", err)
	}
}

// A key only counts for the slot it was used on: reusing it on another slot is a
// normal new hold, not a replay of the first one.
func TestKeyReusedOnOtherSlot(t *testing.T) {
	second := oneSlot[0]
	second.SlotID = "2026-12-01T10:45"
	st := New([]slotstore.Slot{oneSlot[0], second})
	ctx := context.Background()

	st.Hold(ctx, "clinic-1", oneSlot[0].SlotID, "patient-1", "key-A")
	h, err := st.Hold(ctx, "clinic-1", second.SlotID, "patient-1", "key-A")
	if err != nil || h.SlotID != second.SlotID {
		t.Fatalf("expected a real hold on the second slot, got %+v, %v", h, err)
	}
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 0 {
		t.Fatalf("both slots should be held, got %+v", open)
	}
}

// A retry that arrives after the patient released (and someone else took the
// slot) must not be told it still has the slot.
func TestRetryAfterSlotTakenByOther(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()
	slot := oneSlot[0].SlotID

	h, _ := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	st.Release(ctx, h)
	st.Hold(ctx, "clinic-1", slot, "patient-2", "key-B")
	if _, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("late retry: expected ErrSlotTaken, got %v", err)
	}
}

// Confirm twice (a retry after a lost reply) succeeds both times; nobody else can confirm.
func TestConfirmRetryIsSafe(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()

	h, _ := st.Hold(ctx, "clinic-1", oneSlot[0].SlotID, "patient-1", "key-A")
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("first confirm: %v", err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("retried confirm should succeed, got %v", err)
	}
	other := h
	other.PatientID = "patient-2"
	if err := st.Confirm(ctx, other); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("expected ErrHoldExpired for another patient, got %v", err)
	}
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 0 {
		t.Fatalf("booked slot should not be listed, got %+v", open)
	}
}

// Release puts a held slot back in the list; releasing twice fails.
func TestReleaseReopensSlot(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()

	h, _ := st.Hold(ctx, "clinic-1", oneSlot[0].SlotID, "patient-1", "key-A")
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 0 {
		t.Fatalf("held slot should not be listed, got %+v", open)
	}
	if err := st.Release(ctx, h); err != nil {
		t.Fatalf("release: %v", err)
	}
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 1 {
		t.Fatalf("released slot should be listed again, got %+v", open)
	}
	if err := st.Release(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("second release: expected ErrHoldExpired, got %v", err)
	}
}

// Hold, confirm, then a retried Hold (its first reply was lost) gets the receipt
// back instead of "slot taken".
func TestHoldRetryAfterConfirm(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()
	slot := oneSlot[0].SlotID

	first, _ := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	if err := st.Confirm(ctx, first); err != nil {
		t.Fatal(err)
	}
	retry, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	if err != nil || !retry.ExpiresAt.Equal(first.ExpiresAt) || !retry.Replayed {
		t.Fatalf("retry after confirm: expected the original receipt marked Replayed, got %+v, %v", retry, err)
	}
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 0 {
		t.Fatalf("slot must stay booked, got %+v", open)
	}
}

// A retry that arrives after the patient's own hold expired really holds the
// slot again (a new write), so it is not marked Replayed.
func TestRetryAfterOwnHoldExpiredIsNotReplay(t *testing.T) {
	st := New(oneSlot)
	ctx := context.Background()
	slot := oneSlot[0].SlotID

	st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	st.slots[key("clinic-1", slot)].HoldUntil = time.Now().Add(-time.Second) // make the hold run out
	h, err := st.Hold(ctx, "clinic-1", slot, "patient-1", "key-A")
	if err != nil || h.Replayed || !h.ExpiresAt.After(time.Now()) {
		t.Fatalf("expected a fresh hold (not a replay), got %+v, %v", h, err)
	}
}
