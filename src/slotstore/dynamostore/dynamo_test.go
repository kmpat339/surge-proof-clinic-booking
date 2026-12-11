package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// These tests need DynamoDB Local. Run it, then point the tests at it:
//   docker run -d -p 8000:8000 amazon/dynamodb-local
//   DYNAMODB_ENDPOINT=http://localhost:8000 AWS_REGION=us-east-1 \
//     AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local go test ./src/slotstore/dynamostore/
// Without DYNAMODB_ENDPOINT they are skipped.

const slotID = "2026-12-14T09:00"

// newTestStore creates a fresh table (unique name per test), fills it with the
// given slots, and deletes the table when the test ends.
func newTestStore(t *testing.T, slots ...map[string]types.AttributeValue) *Store {
	t.Helper()
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		t.Skip("DYNAMODB_ENDPOINT not set, skipping DynamoDB Local tests")
	}
	ctx := context.Background()
	db, err := NewClient(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}

	table := fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano())
	_, err = db.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(table),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("clinic_id"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("slot_id"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("clinic_id"), KeyType: types.KeyTypeHash}, // partition key
			{AttributeName: aws.String("slot_id"), KeyType: types.KeyTypeRange},  // sort key
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String(table)}) })

	for _, item := range slots {
		if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item}); err != nil {
			t.Fatal(err)
		}
	}
	return New(db, table)
}

// openSlot is one open covid-vaccine slot at clinic-1.
func openSlot() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"clinic_id": str("clinic-1"), "slot_id": str(slotID),
		"type": str("covid-vaccine"), "status": str("open"),
	}
}

// 100 patients race for one slot at the same instant: exactly one may win.
// Same test as the memstore race, but now DynamoDB is the referee.
func TestHoldRaceOneWinner(t *testing.T) {
	st := newTestStore(t, openSlot())
	start := make(chan struct{})
	var wg sync.WaitGroup
	var winners, taken atomic.Int64

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // line everyone up, then release them together
			_, err := st.Hold(context.Background(), "clinic-1", slotID, fmt.Sprintf("p%d", i), fmt.Sprintf("k%d", i))
			switch {
			case err == nil:
				winners.Add(1)
			case errors.Is(err, slotstore.ErrSlotTaken):
				taken.Add(1)
			default:
				t.Errorf("patient %d: unexpected error %v", i, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	t.Logf("dynamodb conditional write: %d winner, %d told slot taken", winners.Load(), taken.Load())
	if winners.Load() != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", winners.Load())
	}
}

// Holding a slot that doesn't exist returns ErrNotFound, not ErrSlotTaken.
func TestHoldNotFound(t *testing.T) {
	st := newTestStore(t)
	if _, err := st.Hold(context.Background(), "clinic-1", "nope", "p1", "k1"); !errors.Is(err, slotstore.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

// A retry with the same key returns the original receipt (no timer reset);
// another patient can't, even with the same key.
func TestHoldRetrySameKey(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()

	first, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // so a reset timer would show a later expiry
	retry, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
	if err != nil || !retry.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("retry: expected the original receipt %+v (same expiry), got %+v, %v", first, retry, err)
	}
	if first.Replayed || !retry.Replayed {
		t.Fatalf("Replayed: first hold should be false, retry true; got %v and %v", first.Replayed, retry.Replayed)
	}
	if _, err := st.Hold(ctx, "clinic-1", slotID, "p2", "key-A"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("other patient with same key: expected ErrSlotTaken, got %v", err)
	}
	if _, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-B"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("same patient, new key: expected ErrSlotTaken, got %v", err)
	}
}

// A hold that ran out a minute ago doesn't block a new patient.
func TestHoldAfterExpiry(t *testing.T) {
	expired := openSlot()
	expired["status"] = str("held")
	expired["held_by"] = str("p-old")
	expired["hold_until"] = millis(time.Now().Add(-time.Minute))
	st := newTestStore(t, expired)

	if _, err := st.Hold(context.Background(), "clinic-1", slotID, "p-new", "k1"); err != nil {
		t.Fatalf("expected hold on expired slot to work, got %v", err)
	}
}

// Confirm works once, again on retry, and never for another patient.
func TestConfirmRetryIsSafe(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()

	h, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("first confirm: %v", err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("retried confirm should succeed, got %v", err)
	}
	other := h
	other.PatientID = "p2"
	if err := st.Confirm(ctx, other); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("other patient: expected ErrHoldExpired, got %v", err)
	}
}

// An expired hold can't be confirmed, and a missing slot gives ErrHoldExpired.
func TestConfirmExpiredOrMissing(t *testing.T) {
	expired := openSlot()
	expired["status"] = str("held")
	expired["held_by"] = str("p1")
	expired["hold_until"] = millis(time.Now().Add(-time.Minute))
	st := newTestStore(t, expired)
	ctx := context.Background()

	if err := st.Confirm(ctx, slotstore.Hold{ClinicID: "clinic-1", SlotID: slotID, PatientID: "p1"}); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("expired hold: expected ErrHoldExpired, got %v", err)
	}
	if err := st.Confirm(ctx, slotstore.Hold{ClinicID: "clinic-1", SlotID: "nope", PatientID: "p1"}); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("missing slot: expected ErrHoldExpired, got %v", err)
	}
}

// Release reopens the slot (it shows in ListOpen again); a second release fails.
func TestReleaseReopensSlot(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()

	h, _ := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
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

// ListOpen keeps open and expired-hold slots of the asked type, and drops live
// holds, bookings, other types, and other clinics.
func TestListOpenFilters(t *testing.T) {
	slot := func(id, typ, status string, holdUntil time.Duration) map[string]types.AttributeValue {
		it := map[string]types.AttributeValue{
			"clinic_id": str("clinic-1"), "slot_id": str(id), "type": str(typ), "status": str(status),
			"start": str("2026-12-14T" + id[len(id)-5:] + ":00Z"),
		}
		if status == "held" {
			it["held_by"] = str("someone")
			it["hold_until"] = millis(time.Now().Add(holdUntil))
		}
		return it
	}
	otherClinic := openSlot()
	otherClinic["clinic_id"] = str("clinic-2")

	st := newTestStore(t,
		slot("2026-12-14T09:00", "covid-vaccine", "open", 0),            // keep
		slot("2026-12-14T09:15", "covid-vaccine", "held", -time.Minute), // keep: hold expired
		slot("2026-12-14T09:30", "covid-vaccine", "held", time.Minute),  // drop: live hold
		slot("2026-12-14T09:45", "covid-vaccine", "booked", 0),          // drop: booked
		slot("2026-12-14T10:00", "flu-shot", "open", 0),                 // drop: other type
		otherClinic, // drop: other clinic
	)

	open, err := st.ListOpen(context.Background(), "clinic-1", "covid-vaccine")
	if err != nil {
		t.Fatal(err)
	}
	if len(open) != 2 || open[0].SlotID != "2026-12-14T09:00" || open[1].SlotID != "2026-12-14T09:15" {
		t.Fatalf("expected 09:00 and 09:15, got %+v", open)
	}
	if open[1].Status != slotstore.StatusOpen || open[0].Start.Hour() != 9 {
		t.Fatalf("expected status open and a parsed start time, got %+v", open[1])
	}
}

// Hold, confirm, then a retried Hold (its first reply was lost) gets the receipt
// back instead of "slot taken", and the slot stays booked.
func TestHoldRetryAfterConfirm(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()

	first, _ := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
	if err := st.Confirm(ctx, first); err != nil {
		t.Fatal(err)
	}
	retry, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A")
	if err != nil || !retry.ExpiresAt.Equal(first.ExpiresAt) || !retry.Replayed {
		t.Fatalf("retry after confirm: expected the original receipt marked Replayed, got %+v, %v", retry, err)
	}
	if open, _ := st.ListOpen(ctx, "clinic-1", "covid-vaccine"); len(open) != 0 {
		t.Fatalf("slot must stay booked, got %+v", open)
	}
}

// E2 baseline: naive read-then-write lets many patients "win" the same slot,
// because nothing re-checks the slot between the read and the write. How many
// depends on timing, so run up to 5 rounds (fresh slot each time) and require
// at least one double-booking.
func TestNaiveHoldDoubleBooks(t *testing.T) {
	for round := 1; round <= 5; round++ {
		st := newTestStore(t, openSlot())
		start := make(chan struct{})
		var wg sync.WaitGroup
		var winners atomic.Int64

		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				if _, err := st.NaiveHold(context.Background(), "clinic-1", slotID, fmt.Sprintf("p%d", i), fmt.Sprintf("k%d", i)); err == nil {
					winners.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		t.Logf("naive, round %d: %d of 100 patients were told they got the slot", round, winners.Load())
		if winners.Load() > 1 {
			return // double-booked, as expected
		}
	}
	t.Fatal("expected naive to double-book in at least 1 of 5 rounds")
}

// Naive still says "taken" when the slot was already held before it read.
func TestNaiveHoldSeesTakenSlot(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()
	if _, err := st.Hold(ctx, "clinic-1", slotID, "p1", "k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.NaiveHold(ctx, "clinic-1", slotID, "p2", "k2"); !errors.Is(err, slotstore.ErrSlotTaken) {
		t.Fatalf("expected ErrSlotTaken, got %v", err)
	}
	if _, err := st.NaiveHold(ctx, "clinic-1", "nope", "p2", "k2"); !errors.Is(err, slotstore.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

// A retry after the patient's own hold expired really holds the slot again
// (the conditional write succeeds), so it is not marked Replayed.
func TestRetryAfterOwnHoldExpiredIsNotReplay(t *testing.T) {
	expired := openSlot()
	expired["status"] = str("held")
	expired["held_by"] = str("p1")
	expired["hold_key"] = str("key-A")
	expired["hold_until"] = millis(time.Now().Add(-time.Second))
	st := newTestStore(t, expired)

	h, err := st.Hold(context.Background(), "clinic-1", slotID, "p1", "key-A")
	if err != nil || h.Replayed || !h.ExpiresAt.After(time.Now()) {
		t.Fatalf("expected a fresh hold (not a replay), got %+v, %v", h, err)
	}
}
