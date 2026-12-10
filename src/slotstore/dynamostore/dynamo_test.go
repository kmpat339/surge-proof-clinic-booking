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

// A retry with the same key gets the slot again; another patient can't, even
// with the same key.
func TestHoldRetrySameKey(t *testing.T) {
	st := newTestStore(t, openSlot())
	ctx := context.Background()

	if _, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Hold(ctx, "clinic-1", slotID, "p1", "key-A"); err != nil {
		t.Fatalf("retry should succeed, got %v", err)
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
