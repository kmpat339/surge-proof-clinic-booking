// Package dynamostore is the real slot store: every slot is one item in a
// DynamoDB table, and every change is a conditional write, so DynamoDB itself
// decides who gets a slot when many servers race for it.
//
// Table: partition key clinic_id (S), sort key slot_id (S). Item attributes:
// type, start, status (open/held/booked), held_by, hold_until (Unix ms),
// hold_key (idempotency key of the current hold).
package dynamostore

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Store talks to one DynamoDB table.
type Store struct {
	db    *dynamodb.Client
	table string
}

// compile-time check: the build fails if Store stops matching the slotstore.Store interface
var _ slotstore.Store = (*Store)(nil)

// New wraps an existing DynamoDB client.
// Input: the client and the table name. Output: the store.
func New(db *dynamodb.Client, table string) *Store {
	return &Store{db: db, table: table}
}

// NewClient builds a DynamoDB client from the environment (AWS_REGION, and
// credentials from the ECS task role on AWS).
// Input: endpoint, e.g. "http://localhost:8000" for DynamoDB Local, or "" for real AWS.
// Output: the client, or an error if the AWS config can't be loaded.
func NewClient(ctx context.Context, endpoint string) (*dynamodb.Client, error) {
	// the SDK's default HTTP client keeps only a few idle connections per host,
	// which capped one task at ~183 req/s in our baseline; allow 100
	httpClient := awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = 100
		t.MaxIdleConnsPerHost = 100
	})

	cfg, err := config.LoadDefaultConfig(ctx, config.WithHTTPClient(httpClient))
	if err != nil {
		return nil, err
	}
	return dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint) // point at DynamoDB Local instead of AWS
		}
	}), nil
}

// Hold reserves a slot for HoldDuration with ONE conditional write. DynamoDB
// applies the write only if the slot exists and is open, or its old hold
// expired. Two servers racing for one slot can't both pass: DynamoDB applies
// writes to one item one at a time, so the second sees the first's "held".
// A retry (the slot is still held, or already booked, by this patient under
// this same idempotency key) gets the original receipt back and writes nothing,
// so retrying can't extend a hold.
// Input: clinic, slot, patient, idempotency key (empty = no retry protection).
// Output: a Hold receipt, or ErrNotFound / ErrSlotTaken, or a DynamoDB error.
func (s *Store) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	now := time.Now()
	// rounded to whole milliseconds (what DynamoDB stores), so a retry's receipt
	// matches the first one exactly
	until := time.UnixMilli(now.Add(slotstore.HoldDuration).UnixMilli())

	_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:        aws.String(s.table),
		Key:              itemKey(clinicID, slotID),
		UpdateExpression: aws.String("SET #st = :held, held_by = :p, hold_until = :until, hold_key = :k"),
		// the check DynamoDB runs before writing; status is a DynamoDB reserved
		// word, so it goes through the #st placeholder
		ConditionExpression:      aws.String("attribute_exists(clinic_id) AND (#st = :open OR (#st = :held AND hold_until < :now))"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":open":  str(string(slotstore.StatusOpen)),
			":held":  str(string(slotstore.StatusHeld)),
			":p":     str(patientID),
			":k":     str(idempotencyKey),
			":now":   millis(now),
			":until": millis(until),
		},
		// if the check fails, send back the item as it was, so we can tell
		// "doesn't exist" from "someone else has it" without a second read
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err != nil {
		var failed *types.ConditionalCheckFailedException
		if errors.As(err, &failed) { // errors.As: "is this error (or one it wraps) that type?"
			old := failed.Item // the slot as it was when DynamoDB refused
			if len(old) == 0 {
				return slotstore.Hold{}, slotstore.ErrNotFound // no item came back = no such slot
			}

			// a retry: still my live hold (or my booking) under my key, so hand
			// back the original receipt with its original expiry, nothing written
			exp := getMillis(old, "hold_until")
			st := getS(old, "status")
			mine := idempotencyKey != "" && getS(old, "held_by") == patientID && getS(old, "hold_key") == idempotencyKey
			if mine && (st == string(slotstore.StatusBooked) || (st == string(slotstore.StatusHeld) && now.Before(exp))) {
				return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: exp, Replayed: true}, nil
			}
			return slotstore.Hold{}, slotstore.ErrSlotTaken
		}
		return slotstore.Hold{}, err // a real failure (network, throttling, ...)
	}

	return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until}, nil
}

// Confirm turns a live hold into a booking with one conditional write: only if
// the slot is held by this patient and not expired, or already booked by this
// patient (a retry after a lost reply, which reports success again).
// Input: the Hold receipt. Output: nil, ErrHoldExpired, or a DynamoDB error.
func (s *Store) Confirm(ctx context.Context, h slotstore.Hold) error {
	_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table),
		Key:       itemKey(h.ClinicID, h.SlotID),
		// hold_until stays, so a retried Hold can return the original receipt;
		// booked slots are never treated as free, whatever hold_until says
		UpdateExpression:         aws.String("SET #st = :booked"),
		ConditionExpression:      aws.String("held_by = :p AND ((#st = :held AND hold_until > :now) OR #st = :booked)"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":booked": str(string(slotstore.StatusBooked)),
			":held":   str(string(slotstore.StatusHeld)),
			":p":      str(h.PatientID),
			":now":    millis(time.Now()),
		},
	})
	return holdErr(err)
}

// Release gives a held slot back early with one conditional write: only if it
// is still held by this patient and not expired.
// Input: the Hold receipt. Output: nil, ErrHoldExpired, or a DynamoDB error.
func (s *Store) Release(ctx context.Context, h slotstore.Hold) error {
	_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(s.table),
		Key:                      itemKey(h.ClinicID, h.SlotID),
		UpdateExpression:         aws.String("SET #st = :open REMOVE held_by, hold_until, hold_key"), // back to a clean open slot
		ConditionExpression:      aws.String("#st = :held AND held_by = :p AND hold_until > :now"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":open": str(string(slotstore.StatusOpen)),
			":held": str(string(slotstore.StatusHeld)),
			":p":    str(h.PatientID),
			":now":  millis(time.Now()),
		},
	})
	return holdErr(err)
}

// holdErr maps a failed Confirm/Release condition to ErrHoldExpired (the slot
// is missing, not held by this patient, or the hold ran out); other errors pass through.
func holdErr(err error) error {
	var failed *types.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		return slotstore.ErrHoldExpired
	}
	return err // nil on success
}

// ListOpen returns the slots of one type at a clinic that can be held now:
// open, or held with an expired hold (shown as open).
// It Queries the clinic's partition (all its slots, sorted by slot_id), and a
// filter drops the rest. The filter runs inside DynamoDB after reading, so it
// still reads (and bills for) every slot of the clinic.
// Reads are eventually consistent (half the cost): a slightly stale list is
// fine, because Hold re-checks the slot with its condition anyway.
// Input: clinicID, apptType. Output: the slots (may be empty), or a DynamoDB error.
func (s *Store) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	// type and status are reserved words, hence the #placeholders
	paginator := dynamodb.NewQueryPaginator(s.db, &dynamodb.QueryInput{
		TableName:                aws.String(s.table),
		KeyConditionExpression:   aws.String("clinic_id = :c"),
		FilterExpression:         aws.String("#ty = :t AND (#st = :open OR (#st = :held AND hold_until < :now))"),
		ExpressionAttributeNames: map[string]string{"#ty": "type", "#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":c":    str(clinicID),
			":t":    str(apptType),
			":open": str(string(slotstore.StatusOpen)),
			":held": str(string(slotstore.StatusHeld)),
			":now":  millis(time.Now()),
		},
	})

	open := []slotstore.Slot{}     // empty list, not nil, so the API returns [] instead of null
	for paginator.HasMorePages() { // one Query returns at most 1 MB, so keep asking for the next page
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			start, _ := time.Parse(time.RFC3339, getS(item, "start")) // zero time if missing
			open = append(open, slotstore.Slot{
				ClinicID: getS(item, "clinic_id"),
				SlotID:   getS(item, "slot_id"),
				Type:     getS(item, "type"),
				Start:    start,
				Status:   slotstore.StatusOpen,
			})
		}
	}
	return open, nil
}

// getS reads a string attribute from an item, or "" if it's missing or not a string.
func getS(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok { // type assertion: "is it a string attribute?"
		return v.Value
	}
	return ""
}

// getMillis reads a Unix-milliseconds number attribute back into a time, or
// the zero time if it's missing or not a number.
func getMillis(item map[string]types.AttributeValue, name string) time.Time {
	v, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		return time.Time{}
	}
	ms, err := strconv.ParseInt(v.Value, 10, 64) // DynamoDB sends numbers as strings
	if err != nil {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// itemKey builds the primary key (partition + sort key) of one slot item.
func itemKey(clinicID, slotID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"clinic_id": str(clinicID), "slot_id": str(slotID)}
}

// str wraps a Go string as a DynamoDB string attribute (type S).
func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

// millis stores a time as a DynamoDB number (type N) of Unix milliseconds, so
// conditions can compare it with "now" (DynamoDB sends numbers as strings).
func millis(t time.Time) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(t.UnixMilli(), 10)}
}
