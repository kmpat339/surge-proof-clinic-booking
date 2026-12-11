//go:build !nodynamo

package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/loadgen"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// dynamoTarget drives Khush's DynamoDB store directly (no API in between),
// so E6 compares store against store.
type dynamoTarget struct {
	*dynamostore.Store
	db    *dynamodb.Client
	table string
}

func newDynamoTarget(ctx context.Context, table, endpoint string) (loadgen.Target, error) {
	db, err := dynamostore.NewClient(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return &dynamoTarget{Store: dynamostore.New(db, table), db: db, table: table}, nil
}

func (t *dynamoTarget) Name() string { return "dynamodb" }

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

func (t *dynamoTarget) writeBatch(ctx context.Context, reqs []types.WriteRequest) error {
	backoff := 50 * time.Millisecond
	for attempt := 0; len(reqs) > 0; attempt++ {
		out, err := t.db.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{t.table: reqs},
		})
		if err != nil {
			return fmt.Errorf("batch write: %w", err)
		}
		reqs = out.UnprocessedItems[t.table]
		if len(reqs) == 0 {
			return nil
		}
		if attempt > 20 {
			return fmt.Errorf("batch write: %d items still unprocessed after retries", len(reqs))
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
