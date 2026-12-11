// Command seed fills the DynamoDB slot table with open slots, after wiping
// whatever is there, so every experiment run starts from the same state.
//
//	go run ./src/seed -table clinic-slots -clinics 50 -slots-per-type 10 # real AWS
//	go run ./src/seed -table clinic-slots -clinics 1 -slots-per-type 1 \
//	    -endpoint http://localhost:8001                                     # DynamoDB Local
//	go run ./src/seed -table clinic-slots -types covid-vaccine,flu-shot,checkup ...
//
// Slots come from slotstore.DemoSlots, so their IDs match the API's demo data:
// clinics x types x slots-per-type slots in total. -types defaults to
// covid-vaccine,flu-shot, the same as the API's in-memory demo.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
)

// batchSize is the most items one BatchWriteItem call may carry (a DynamoDB limit).
const batchSize = 25

func main() {
	// command-line flags, each with a default and a help line (go run ./src/seed -h lists them)
	table := flag.String("table", os.Getenv("TABLE_NAME"), "DynamoDB table (default: $TABLE_NAME)")
	endpoint := flag.String("endpoint", os.Getenv("DYNAMODB_ENDPOINT"), "DynamoDB Local URL; empty = real AWS (default: $DYNAMODB_ENDPOINT)")
	clinics := flag.Int("clinics", 3, "number of clinics")
	typeList := flag.String("types", strings.Join(slotstore.DefaultTypes, ","), "appointment types, comma-separated")
	perType := flag.Int("slots-per-type", 8, "slots for each appointment type, per clinic")
	flag.Parse()
	if *table == "" {
		log.Fatal("set -table or TABLE_NAME")
	}
	if *clinics < 1 || *perType < 1 {
		log.Fatal("-clinics and -slots-per-type must be at least 1") // else it would wipe and write nothing
	}
	types, err := parseTypes(*typeList)
	if err != nil {
		log.Fatal(err)
	}

	// the same client the booking service uses (local copy if -endpoint is set)
	ctx := context.Background()
	db, err := dynamostore.NewClient(ctx, *endpoint)
	if err != nil {
		log.Fatal(err)
	}

	// 1. only create the table locally; on AWS, Terraform owns it
	if *endpoint != "" {
		if err := createTableIfMissing(ctx, db, *table); err != nil {
			log.Fatal("create table: ", err)
		}
	}

	// 2. delete everything left from the last run (held / booked slots)
	start := time.Now()
	deleted, err := wipe(ctx, db, *table)
	if err != nil {
		log.Fatal("wipe: ", err)
	}

	// 3. write fresh open slots
	slots := slotstore.DemoSlots(*clinics, types, *perType)
	if err := putSlots(ctx, db, *table, slots); err != nil {
		log.Fatal("put: ", err)
	}
	log.Printf("table %s: deleted %d old items, wrote %d open slots (%d clinics x %d types x %d) in %s",
		*table, deleted, len(slots), *clinics, len(types), *perType, time.Since(start).Round(time.Millisecond))
}

// parseTypes splits "covid-vaccine, flu-shot" into its types, trimming spaces.
// Output: the types, or an error if the list is empty or repeats a type
// (a repeated type would get two blocks of slots under the same name).
func parseTypes(list string) ([]string, error) {
	var types []string
	seen := map[string]bool{}
	for _, t := range strings.Split(list, ",") {
		t = strings.TrimSpace(t)
		if t == "" {
			continue // allows a trailing comma
		}
		if seen[t] {
			return nil, fmt.Errorf("-types repeats %q", t)
		}
		seen[t] = true
		types = append(types, t)
	}
	if len(types) == 0 {
		return nil, errors.New("-types needs at least one appointment type")
	}
	return types, nil
}

// createTableIfMissing creates the slot table (clinic_id partition key, slot_id
// sort key, on-demand) if it doesn't exist yet, then waits until it's ready.
func createTableIfMissing(ctx context.Context, db *dynamodb.Client, table string) error {
	_, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})
	if err == nil {
		return nil // already there
	}
	var missing *types.ResourceNotFoundException
	if !errors.As(err, &missing) {
		return err // some other problem (credentials, endpoint, ...)
	}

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
		return err
	}
	log.Printf("created table %s", table)

	// a new table takes a moment to become ACTIVE; wait up to a minute
	waiter := dynamodb.NewTableExistsWaiter(db)
	return waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)}, time.Minute)
}

// wipe deletes every item in the table. It Scans (reads the whole table, page
// by page) for just the two key attributes, then deletes in batches of 25.
// Output: how many items it deleted.
func wipe(ctx context.Context, db *dynamodb.Client, table string) (int, error) {
	paginator := dynamodb.NewScanPaginator(db, &dynamodb.ScanInput{
		TableName:            aws.String(table),
		ProjectionExpression: aws.String("clinic_id, slot_id"), // keys only: smaller, cheaper reads
	})
	var deletes []types.WriteRequest
	for paginator.HasMorePages() { // a Scan returns at most 1 MB per page
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return 0, err
		}
		for _, key := range page.Items {
			deletes = append(deletes, types.WriteRequest{DeleteRequest: &types.DeleteRequest{Key: key}})
		}
	}
	return len(deletes), batchWrite(ctx, db, table, deletes)
}

// putSlots writes the slots as fresh items: status open, no hold fields.
func putSlots(ctx context.Context, db *dynamodb.Client, table string, slots []slotstore.Slot) error {
	str := func(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} } // a DynamoDB string
	puts := make([]types.WriteRequest, 0, len(slots))
	for _, sl := range slots {
		puts = append(puts, types.WriteRequest{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{
			"clinic_id": str(sl.ClinicID),
			"slot_id":   str(sl.SlotID),
			"type":      str(sl.Type),
			"start":     str(sl.Start.UTC().Format(time.RFC3339)), // the store's ListOpen parses this back
			"status":    str(string(slotstore.StatusOpen)),
		}}})
	}
	return batchWrite(ctx, db, table, puts)
}

// batchWrite sends write requests 25 at a time. When DynamoDB is busy it hands
// some back as "unprocessed"; those are re-sent after a short, growing pause,
// up to 10 tries per batch (50 ms doubling to ~26 s in total) before giving up.
func batchWrite(ctx context.Context, db *dynamodb.Client, table string, reqs []types.WriteRequest) error {
	for start := 0; start < len(reqs); start += batchSize {
		batch := reqs[start:min(start+batchSize, len(reqs))] // the next (up to) 25; min is built into Go
		pause := 50 * time.Millisecond
		for try := 1; len(batch) > 0; try++ {
			if try > 10 {
				return fmt.Errorf("%d writes still unprocessed after 10 tries", len(batch))
			}
			out, err := db.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]types.WriteRequest{table: batch},
			})
			if err != nil {
				return err
			}
			batch = out.UnprocessedItems[table] // empty when everything went through
			if len(batch) > 0 {
				time.Sleep(pause)
				pause *= 2 // back off so we don't hammer a busy table
			}
		}
	}
	return nil
}
