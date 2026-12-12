//go:build !nodynamo

package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// dynamoTarget drives Khush's DynamoDB store directly (no API in between),
// so E6 compares store against store.
type dynamoTarget struct {
	*dynamostore.Store
	db    *dynamodb.Client
	table string

	// precheck: read the slot (eventually consistent, half a read unit)
	// before the conditional write, and skip the write when it is clearly
	// taken. DynamoDB's answer to the Raft leader's fast path: a rejection
	// then costs a read instead of a write (experiment: fair baselines).
	precheck                     bool
	precheckReads, precheckSkips atomic.Int64
}

func newDynamoTarget(ctx context.Context, table, endpoint string, precheck bool) (loadgen.Target, error) {
	db, err := dynamostore.NewClient(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return &dynamoTarget{Store: dynamostore.New(db, table), db: db, table: table, precheck: precheck}, nil
}

func (t *dynamoTarget) Name() string {
	if t.precheck {
		return "dynamodb-precheck"
	}
	return "dynamodb"
}

// Hold, with -dynamo-precheck, first reads the slot and answers "taken"
// without writing when another patient clearly holds or booked it. The read
// may be stale, so a slot that looks open still goes through the conditional
// write, which decides; correctness never depends on the read.
func (t *dynamoTarget) Hold(ctx context.Context, clinicID, slotID, patientID, key string) (slotstore.Hold, error) {
	if !t.precheck {
		return t.Store.Hold(ctx, clinicID, slotID, patientID, key)
	}
	t.precheckReads.Add(1)
	out, err := t.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(t.table),
		Key: map[string]types.AttributeValue{
			"clinic_id": &types.AttributeValueMemberS{Value: clinicID},
			"slot_id":   &types.AttributeValueMemberS{Value: slotID},
		},
		ProjectionExpression:     aws.String("#st, held_by, hold_until"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
	})
	if err == nil && out.Item != nil {
		st, by := attrS(out.Item, "status"), attrS(out.Item, "held_by")
		until := attrMillis(out.Item, "hold_until")
		taken := st == string(slotstore.StatusBooked) ||
			(st == string(slotstore.StatusHeld) && time.Now().Before(until))
		if taken && by != patientID { // the patient's own hold goes to the store (a retry)
			t.precheckSkips.Add(1)
			return slotstore.Hold{}, slotstore.ErrSlotTaken
		}
	}
	return t.Store.Hold(ctx, clinicID, slotID, patientID, key)
}

// Extra reports the precheck counters (the report's Extra section): writes
// saved and reads added, for the cost comparison.
func (t *dynamoTarget) Extra() map[string]float64 {
	if !t.precheck {
		return nil
	}
	return map[string]float64{"precheck_reads": float64(t.precheckReads.Load()), "precheck_skipped_writes": float64(t.precheckSkips.Load())}
}

func isThrottle(code string) bool {
	switch code {
	case "ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded":
		return true
	}
	return false
}

func attrS(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func attrMillis(item map[string]types.AttributeValue, name string) time.Time {
	if v, ok := item[name].(*types.AttributeValueMemberN); ok {
		if ms, err := strconv.ParseInt(v.Value, 10, 64); err == nil {
			return time.UnixMilli(ms)
		}
	}
	return time.Time{}
}

// Seed writes the dataset's slots as open items, in the same item format as
// the store and the team's seed script (src/seed): clinic_id, slot_id, type,
// status=open, start (RFC 3339 string, which the store's ListOpen parses). BatchWriteItem takes 25 items per call; 16 calls run in parallel, and
// unprocessed items (throttling) are retried with backoff.
func (t *dynamoTarget) Seed(ctx context.Context, d loadgen.Dataset) error {
	slots := d.Slots()
	var batches [][]types.WriteRequest
	for i := 0; i < len(slots); i += 25 {
		var b []types.WriteRequest
		for _, s := range slots[i:min(i+25, len(slots))] {
			b = append(b, types.WriteRequest{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{
				"clinic_id": &types.AttributeValueMemberS{Value: s.ClinicID},
				"slot_id":   &types.AttributeValueMemberS{Value: s.SlotID},
				"type":      &types.AttributeValueMemberS{Value: s.Type},
				"status":    &types.AttributeValueMemberS{Value: "open"},
				"start":     &types.AttributeValueMemberS{Value: s.Start.UTC().Format(time.RFC3339)},
			}}})
		}
		batches = append(batches, b)
	}
	work := make(chan []types.WriteRequest)
	errs := make(chan error, 16)
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range work {
				if err := t.writeBatch(ctx, b); err != nil {
					select {
					case errs <- err:
					default:
					}
				}
			}
		}()
	}
	for _, b := range batches {
		select {
		case work <- b:
		case err := <-errs:
			close(work)
			wg.Wait()
			return err
		}
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

// writeBatch writes 25 items, retrying throttled and unprocessed ones until
// the seed's deadline. One clinic is one partition key, which takes only
// about 1,000 writes/s: seeding a hot clinic is throttled for minutes, which
// is expected, not an error.
func (t *dynamoTarget) writeBatch(ctx context.Context, reqs []types.WriteRequest) error {
	backoff := 50 * time.Millisecond
	for len(reqs) > 0 {
		out, err := t.db.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{t.table: reqs},
		})
		var api smithy.APIError
		switch {
		case err == nil:
			reqs = out.UnprocessedItems[t.table]
			if len(reqs) == 0 {
				return nil
			}
		case errors.As(err, &api) && isThrottle(api.ErrorCode()):
			// the whole batch was throttled: wait and send it again
		default:
			return fmt.Errorf("batch write: %w", err)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return ctx.Err()
		}
		backoff = min(backoff*2, 2*time.Second)
	}
	return nil
}
