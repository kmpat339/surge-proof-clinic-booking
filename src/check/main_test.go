package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// h is a short way to write one history line in the tests.
func h(op, slot, patient, outcome string) line {
	return line{Op: op, Clinic: "clinic-1", Slot: slot, Patient: patient, Outcome: outcome}
}

// Naive-like run: slot A has 3 winners, slot B has 1. Only one patient per slot
// can confirm; the others get hold_expired.
func TestNaiveLikeRun(t *testing.T) {
	r := summarize([]line{
		h("hold", "A", "p1", "ok"), h("hold", "A", "p2", "ok"), h("hold", "A", "p3", "ok"),
		h("hold", "B", "p4", "ok"), h("hold", "B", "p5", "slot_taken"),
		h("confirm", "A", "p3", "ok"), h("confirm", "A", "p1", "hold_expired"), h("confirm", "A", "p2", "hold_expired"),
		h("confirm", "B", "p4", "ok"),
		h("list", "", "p9", "ok"), // lists are ignored
	})
	if r.ExtraWinners != 2 || r.DoubleHeldSlots != 1 || r.SlotsHeld != 2 {
		t.Fatalf("extra=%d doubleHeld=%d held=%d, want 2, 1, 2", r.ExtraWinners, r.DoubleHeldSlots, r.SlotsHeld)
	}
	if !reflect.DeepEqual(r.WinnersPerSlot, map[int]int{1: 1, 3: 1}) {
		t.Fatalf("winners per slot = %v, want 1 slot with 1 and 1 slot with 3", r.WinnersPerSlot)
	}
	if r.DoubleBookedSlot != 0 || r.ConfirmOutcomes["hold_expired"] != 2 || r.HoldOutcomes["slot_taken"] != 1 {
		t.Fatalf("doubleBooked=%d expired=%d taken=%d", r.DoubleBookedSlot, r.ConfirmOutcomes["hold_expired"], r.HoldOutcomes["slot_taken"])
	}
}

// Conditional-like run: one winner everywhere, nothing extra.
func TestConditionalLikeRun(t *testing.T) {
	r := summarize([]line{
		h("hold", "A", "p1", "ok"), h("hold", "A", "p2", "slot_taken"),
		h("hold", "B", "p3", "ok"), h("confirm", "A", "p1", "ok"), h("confirm", "B", "p3", "ok"),
	})
	if r.ExtraWinners != 0 || r.DoubleHeldSlots != 0 || r.DoubleBookedSlot != 0 || r.SlotsBooked != 2 {
		t.Fatalf("got %+v", r)
	}
}

// The same patient told "ok" twice (a retry) counts as one winner, not two.
func TestRetryCountsOnce(t *testing.T) {
	r := summarize([]line{h("hold", "A", "p1", "ok"), h("hold", "A", "p1", "ok"), h("confirm", "A", "p1", "ok"), h("confirm", "A", "p1", "ok")})
	if r.ExtraWinners != 0 || r.DoubleBookedSlot != 0 {
		t.Fatalf("a retry was counted as another winner: %+v", r)
	}
}

// Unknown outcomes are counted on their own, never as winners.
func TestUnknownKeptSeparate(t *testing.T) {
	r := summarize([]line{h("hold", "A", "p1", "ok"), h("hold", "A", "p2", "unknown"), h("confirm", "A", "p1", "unknown")})
	if r.HoldOutcomes["unknown"] != 1 || r.ConfirmOutcomes["unknown"] != 1 || r.ExtraWinners != 0 || r.SlotsBooked != 0 {
		t.Fatalf("got %+v", r)
	}
}

// Two different patients with confirm ok on one slot is a real double-booking.
func TestDoubleBookingCaught(t *testing.T) {
	r := summarize([]line{h("confirm", "A", "p1", "ok"), h("confirm", "A", "p2", "ok")})
	if r.DoubleBookedSlot != 1 {
		t.Fatalf("double-booking not caught: %+v", r)
	}
}

// With the table: a confirmed patient whose slot isn't booked by them is lost.
func TestLostBookings(t *testing.T) {
	r := summarize([]line{h("confirm", "A", "p1", "ok"), h("confirm", "B", "p2", "ok"), h("confirm", "C", "p3", "ok")})
	table := map[string][2]string{ // slot -> status, held_by
		"A": {"booked", "p1"},  // fine
		"B": {"booked", "p99"}, // someone else owns it: lost
		// C missing from the table: lost
	}
	fake := func(_ context.Context, clinic, slot string) (string, string, bool, error) {
		v, ok := table[slot]
		return v[0], v[1], ok, nil
	}
	lost, err := lostBookings(context.Background(), r.confirmed, fake)
	if err != nil {
		t.Fatal(err)
	}
	if len(lost) != 2 || !strings.HasPrefix(lost[0], "clinic-1/B p2") || !strings.HasPrefix(lost[1], "clinic-1/C p3") {
		t.Fatalf("lost = %v, want B/p2 and C/p3", lost)
	}
}

// readHistory reads every file in <run>/history and rejects a broken line.
func TestReadHistory(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "history"), 0o755)
	os.WriteFile(filepath.Join(dir, "history", "a.jsonl"), []byte(
		`{"op":"hold","clinic":"clinic-1","slot":"A","patient":"p1","outcome":"ok","status":201}`+"\n\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "history", "b.jsonl"), []byte(
		`{"op":"confirm","clinic":"clinic-1","slot":"A","patient":"p1","outcome":"ok"}`+"\n"), 0o644)
	lines, files, err := readHistory(dir)
	if err != nil || len(lines) != 2 || files != 2 || lines[0].Patient != "p1" {
		t.Fatalf("got %d lines from %d files, %v", len(lines), files, err)
	}

	os.WriteFile(filepath.Join(dir, "history", "c.jsonl"), []byte("not json\n"), 0o644)
	if _, _, err := readHistory(dir); err == nil {
		t.Fatal("expected an error for a broken line")
	}
	if _, _, err := readHistory(t.TempDir()); err == nil {
		t.Fatal("expected an error for a folder with no history")
	}
}
