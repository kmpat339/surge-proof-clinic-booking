package dynamostore

// This file exists only for experiment E2. The real booking path never uses it.

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// NaiveHold is E2's unsafe baseline: read the slot, decide in Go, then write
// "held" with NO condition. Between the read and the write, other requests can
// also read "open", and every one of them is told it got the slot (the last
// write silently wins in the table).
// It has no retry handling: E2 sends each hold once.
// Measuring it: every write overwrites the last, so the table always ends up
// showing ONE owner. Double-bookings must be counted from client responses
// (how many patients got 201 / 200 for the same slot), never from the table.
// Input: clinic, slot, patient, idempotency key (stored, not checked).
// Output: a Hold receipt, or ErrNotFound / ErrSlotTaken, or a DynamoDB error.
func (s *Store) NaiveHold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	now := time.Now()

	// step 1: read the slot. Strongly consistent (always the latest data), so
	// the only flaw being measured is the gap before the write, not a stale read
	out, err := s.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(s.table),
		Key:            itemKey(clinicID, slotID),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return slotstore.Hold{}, err
	}
	if len(out.Item) == 0 {
		return slotstore.Hold{}, slotstore.ErrNotFound
	}

	// step 2: decide in Go whether it's free (open, or its old hold expired)
	st, exp := getS(out.Item, "status"), getMillis(out.Item, "hold_until")
	free := st == string(slotstore.StatusOpen) || (st == string(slotstore.StatusHeld) && now.After(exp))
	if !free {
		return slotstore.Hold{}, slotstore.ErrSlotTaken
	}

	// step 3: write "held" with no ConditionExpression, so nothing re-checks the
	// slot and the last writer silently overwrites anyone before it
	until := time.UnixMilli(now.Add(slotstore.HoldDuration).UnixMilli())
	_, err = s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(s.table),
		Key:                      itemKey(clinicID, slotID),
		UpdateExpression:         aws.String("SET #st = :held, held_by = :p, hold_until = :until, hold_key = :k"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":held":  str(string(slotstore.StatusHeld)),
			":p":     str(patientID),
			":until": millis(until),
			":k":     str(idempotencyKey),
		},
	})
	if err != nil {
		return slotstore.Hold{}, err
	}
	return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until}, nil
}
