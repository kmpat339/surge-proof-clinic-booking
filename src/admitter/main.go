package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/redis/go-redis/v9"
)

// booking service puts this in the queue 
type ticketMsg struct {
	Ticket	string	`json:"ticket"`
	JoinedMS	int64	`json:"joined_ms"`
}

// holds the line and its connections
type admitter struct {
	queue	*sqs.Client
	queueURL	string
	rdb	*redis.Client
	line	[]ticketMsg
	logger	*slog.Logger
}

// moves every ticket waiting in SQS into the line and deletes it from SQS
func (a *admitter) pull(ctx context.Context) {
	// sqs returns at most 10 messages per call 
	// keep asking until empty
	for range 20 {
		out, err := a.queue.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:	aws.String(a.queueURL),
			MaxNumberOfMessages: 10, 
		})
		if err != nil {
			a.logger.Warn("receive failed", "err", err)
			return
		}
		// queue is empty for now
		if len(out.Messages) == 0 {
			return
		}

		// add each ticket to the line and remmeber message to delete it
		var done []types.DeleteMessageBatchRequestEntry
		for _, m := range out.Messages {
			var t ticketMsg
			if json.Unmarshal([]byte(*m.Body), &t) == nil {
				a.line = append(a.line, t)
			}
			done = append(done, types.DeleteMessageBatchRequestEntry{
				Id: m.MessageId, 
				ReceiptHandle: m.ReceiptHandle,
			})
		}

		// the tickets are in line now so remove from SQS
		if _, err := a.queue.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{
			QueueUrl: aws.String(a.queueURL),
			Entries: done,
		}); err != nil {
			a.logger.Warn("delete failed", "err", err)
		}
	}
}

// lets in up to n random tickets from the line by marking them in redis
func (a *admitter) admit(ctx context.Context, n int) {
	for i := 0; i < n && len(a.line) > 0; i++ {
		// pick a random ticket then remove it by swapping in the last one
		j := rand.IntN(len(a.line))
		t := a.line[j]
		last := len(a.line) - 1
		a.line[j] = a.line[last]
		a.line = a.line[:last]

		// mark it as admitted
		if err := a.rdb.Set(ctx, "wr:admitted:"+t.Ticket, "1", 10*time.Minute).Err(); err != nil {
			a.logger.Warn("admit failed", "ticket", t.Ticket, "err", err)
		}
	}
}

// reads a positive whole number from environment or returns def
func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}




func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// admit 50 per second in 100ms windows
	rate := envInt("ADMIT_RATE", 50)
	window := time.Duration(envInt("ADMIT_WINDOW_MS", 100)) * time.Millisecond
	perWindow := max(1, rate*int(window.Milliseconds())/1000)
	logger.Info("admitter starting", "rate_per_s", rate, "window", window.String(), "per_window", perWindow)

	// aws credentials from task role
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		logger.Error("cant load AWS config", "err", err)
		os.Exit(1)
	}
	a := &admitter{
		queue:	sqs.NewFromConfig(cfg),
		queueURL:	os.Getenv("WAITING_ROOM_QUEUE_URL"), 
		rdb: redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR")}),
		logger: logger,
	}

	// main loop that is once per window. pull new tickets then admit some
	ticker := time.NewTicker(window)
	for range ticker.C {
		a.pull(ctx)
		a.admit(ctx, perWindow)
	}
}

