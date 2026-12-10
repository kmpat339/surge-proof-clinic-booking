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
// (fails for now, until Confirm, Release and ListOpen are added)
// var _ slotstore.Store = (*Store)(nil)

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
// expired, or it is still held by this patient under this same idempotency key
// (a retry). Two servers racing for one slot can't both pass: DynamoDB applies
// writes to one item one at a time, so the second sees the first's "held".
// Input: clinic, slot, patient, idempotency key (empty = no retry protection).
// Output: a Hold receipt, or ErrNotFound / ErrSlotTaken, or a DynamoDB error.
func (s *Store) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	now := time.Now()
	until := now.Add(slotstore.HoldDuration)

	// the check DynamoDB runs before writing; status is a DynamoDB reserved
	// word, so it goes through the #st placeholder
	cond := "attribute_exists(clinic_id) AND (#st = :open OR (#st = :held AND hold_until < :now)"
	if idempotencyKey != "" {
		cond += " OR (#st = :held AND held_by = :p AND hold_key = :k)" // a retry of this same hold
	}
	cond += ")"

	_, err := s.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(s.table),
		Key:                      itemKey(clinicID, slotID),
		UpdateExpression:         aws.String("SET #st = :held, held_by = :p, hold_until = :until, hold_key = :k"),
		ConditionExpression:      aws.String(cond),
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
			if len(failed.Item) == 0 {
				return slotstore.Hold{}, slotstore.ErrNotFound // no item came back = no such slot
			}
			return slotstore.Hold{}, slotstore.ErrSlotTaken
		}
		return slotstore.Hold{}, err // a real failure (network, throttling, ...)
	}

	return slotstore.Hold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, ExpiresAt: until}, nil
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
