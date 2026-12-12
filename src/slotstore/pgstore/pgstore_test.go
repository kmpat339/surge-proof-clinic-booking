package pgstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// These tests need a real Postgres. Point PGSTORE_TEST_URL at one, e.g.
//
//	docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=pw postgres:16
//	PGSTORE_TEST_URL='postgres://postgres:pw@localhost:5432/postgres?sslmode=disable' go test -race ./src/slotstore/pgstore/
//
// Without it they are skipped (CI has no database).
func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	url := os.Getenv("PGSTORE_TEST_URL")
	if url == "" {
		t.Skip("PGSTORE_TEST_URL not set")
	}
	s, err := Open(url, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.EnsureSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Each test gets its own clinic, so tests share one table safely.
	return s, fmt.Sprintf("t-%s-%d", t.Name(), time.Now().UnixNano())
}

func seed(t *testing.T, s *Store, clinic string, ids ...string) {
	t.Helper()
	var slots []slotstore.Slot
	for i, id := range ids {
		slots = append(slots, slotstore.Slot{ClinicID: clinic, SlotID: id, Type: "covid",
			Start: time.Date(2026, 12, 14, 9, i, 0, 0, time.UTC)})
	}
	if err := s.Seed(context.Background(), slots); err != nil {
		t.Fatal(err)
	}
}

func TestHoldConfirmRelease(t *testing.T) {
	s, c := testStore(t)
	ctx := context.Background()
	seed(t, s, c, "a", "b")

	h, err := s.Hold(ctx, c, "a", "alice", "k1")
	if err != nil || h.ExpiresAt.Before(time.Now()) || h.Replayed {
		t.Fatalf("hold: %+v %v", h, err)
	}
	if _, err := s.Hold(ctx, c, "a", "bob", "k2"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("second patient: %v", err)
	}
	if _, err := s.Hold(ctx, c, "nope", "bob", "k3"); !errors.Is(err, slotstore.ErrNotFound) {
		t.Fatalf("unknown slot: %v", err)
	}
	// A retry with the same key gets the same receipt and writes nothing.
	again, err := s.Hold(ctx, c, "a", "alice", "k1")
	if err != nil || !again.ExpiresAt.Equal(h.ExpiresAt) || !again.Replayed {
		t.Fatalf("retry: %+v %v, want %v", again, err, h.ExpiresAt)
	}
	// The same patient with a NEW key is a new request: the slot is taken.
	if _, err := s.Hold(ctx, c, "a", "alice", "other"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("new key: %v", err)
	}
	open, err := s.ListOpen(ctx, c, "covid")
	if err != nil || len(open) != 1 || open[0].SlotID != "b" {
		t.Fatalf("list: %+v %v", open, err)
	}
	if err := s.Confirm(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := s.Confirm(ctx, h); err != nil { // retry after a lost reply
		t.Fatalf("confirm retry: %v", err)
	}
	if again, err := s.Hold(ctx, c, "a", "alice", "k1"); err != nil || !again.ExpiresAt.Equal(h.ExpiresAt) {
		t.Fatalf("hold retry after confirm: %+v %v", again, err)
	}
	if err := s.Release(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("release after confirm: %v", err)
	}

	hb, err := s.Hold(ctx, c, "b", "bob", "kb")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Release(ctx, hb); err != nil {
		t.Fatal(err)
	}
	if err := s.Confirm(ctx, hb); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("confirm after release: %v", err)
	}
	if _, err := s.Hold(ctx, c, "b", "carol", "kc"); err != nil {
		t.Fatalf("released slot not free: %v", err)
	}
}

// An expired hold frees the slot: it is listed again, can't be confirmed, and
// someone else can hold it.
func TestExpiredHold(t *testing.T) {
	s, c := testStore(t)
	ctx := context.Background()
	seed(t, s, c, "a")
	h, err := s.Hold(ctx, c, "a", "alice", "k1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE slots SET hold_until = now() - interval '1 second' WHERE clinic_id = $1`, c); err != nil {
		t.Fatal(err)
	}
	if open, _ := s.ListOpen(ctx, c, "covid"); len(open) != 1 {
		t.Fatalf("expired hold not listed as open: %+v", open)
	}
	if err := s.Confirm(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("confirm after expiry: %v", err)
	}
	if _, err := s.Hold(ctx, c, "a", "alice", "k1"); err != nil {
		t.Fatalf("retry of an expired hold should hold again: %v", err)
	}
	if _, err := s.Hold(ctx, c, "a", "bob", "k2"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("bob: %v", err)
	}
}

// Many patients race for one slot: exactly one wins (the row lock serializes
// them), everyone else is told it is taken.
func TestRaceOneWinner(t *testing.T) {
	s, c := testStore(t)
	seed(t, s, c, "hot")
	var wins, taken atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.Hold(context.Background(), c, "hot", fmt.Sprintf("p%d", i), fmt.Sprintf("k%d", i))
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, slotstore.ErrSlotTaken):
				taken.Add(1)
			default:
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 || taken.Load() != 199 {
		t.Fatalf("wins=%d taken=%d", wins.Load(), taken.Load())
	}
}

// Seeding twice keeps existing slots (and their holds) as they are.
func TestSeedIsIdempotent(t *testing.T) {
	s, c := testStore(t)
	ctx := context.Background()
	seed(t, s, c, "a", "b")
	if _, err := s.Hold(ctx, c, "a", "alice", "k"); err != nil {
		t.Fatal(err)
	}
	seed(t, s, c, "a", "b", "c")
	open, _ := s.ListOpen(ctx, c, "covid")
	if len(open) != 2 || open[0].SlotID != "b" || open[1].SlotID != "c" {
		t.Fatalf("after reseeding: %+v", open)
	}
}
