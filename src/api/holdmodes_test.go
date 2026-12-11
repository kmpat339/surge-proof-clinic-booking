package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// These tests need DynamoDB Local (see src/slotstore/dynamostore/dynamo_test.go);
// they are skipped when DYNAMODB_ENDPOINT is not set.

// newLockTestStore makes a fresh table holding one open slot.
func newLockTestStore(t *testing.T) *dynamostore.Store {
	t.Helper()
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		t.Skip("DYNAMODB_ENDPOINT not set, skipping DynamoDB Local tests")
	}
	ctx := context.Background()
	db, err := dynamostore.NewClient(ctx, endpoint)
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
			{AttributeName: aws.String("clinic_id"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("slot_id"), KeyType: types.KeyTypeRange},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String(table)}) })
	_, err = db.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: map[string]types.AttributeValue{
		"clinic_id": &types.AttributeValueMemberS{Value: "clinic-1"},
		"slot_id":   &types.AttributeValueMemberS{Value: "09:00"},
		"type":      &types.AttributeValueMemberS{Value: "covid-vaccine"},
		"status":    &types.AttributeValueMemberS{Value: "open"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return dynamostore.New(db, table)
}

// raceServers sends 100 holds for the one slot at the same instant, spread
// round-robin over the given "servers" (one hold function each).
// Output: how many patients were told they got the slot.
func raceServers(servers []holdFunc) int64 {
	start := make(chan struct{})
	var wg sync.WaitGroup
	var winners atomic.Int64
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			hold := servers[i%len(servers)] // patient i goes to server i mod n, like a load balancer
			if _, err := hold(context.Background(), "clinic-1", "09:00", fmt.Sprintf("p%d", i), fmt.Sprintf("k%d", i)); err == nil {
				winners.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	return winners.Load()
}

// One server: its lock lines up every request, so exactly one patient wins.
func TestLockOneServerOneWinner(t *testing.T) {
	dyn := newLockTestStore(t)
	winners := raceServers([]holdFunc{lockedHold(dyn)})
	t.Logf("lock, 1 server: %d winner(s)", winners)
	if winners != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", winners)
	}
}

// Four servers: each has its own lock, so requests on different servers can
// still overlap and several patients "win" the same slot. Whether they overlap
// depends on timing, so a single race can come out clean by luck; run up to 5
// rounds (fresh slot each time) and require at least one double-booking.
func TestLockFourServersDoubleBooks(t *testing.T) {
	for round := 1; round <= 5; round++ {
		dyn := newLockTestStore(t)
		servers := []holdFunc{lockedHold(dyn), lockedHold(dyn), lockedHold(dyn), lockedHold(dyn)}
		winners := raceServers(servers)
		t.Logf("lock, 4 servers, round %d: %d winner(s)", round, winners)
		if winners > 1 {
			return // double-booked, as expected
		}
	}
	t.Fatal("expected the per-server lock to double-book across servers in at least 1 of 5 rounds")
}
