// Command smoke is a stand-in booking service for testing the infrastructure before the
// real service exists. It follows the same deploy contract (infra/deploy-contract.md):
// listens on PORT, answers GET /health, serves GET /metrics, and reads the same env vars.
//
// GET /smoke checks, from inside a task, that every dependency is reachable:
// TABLE_NAME (and any *_TABLE) in DynamoDB, Redis at REDIS_ADDR, and the SQS waiting-room queue.
// It answers 200 if all pass, 503 otherwise, with one JSON entry per check.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// check is the result of one dependency check.
type check struct {
	Name   string  `json:"name"`
	OK     bool    `json:"ok"`
	Millis float64 `json:"ms"`
	Detail string  `json:"detail"`
}

type server struct {
	ddb    *dynamodb.Client
	sqs    *sqs.Client
	tables map[string]string // env var name => table name
	redis  string
	queue  string
	az     string // availability zone of this task, from ECS task metadata
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		logger.Error("load aws config", "err", err)
		os.Exit(1)
	}

	s := &server{
		ddb:    dynamodb.NewFromConfig(cfg),
		sqs:    sqs.NewFromConfig(cfg),
		tables: tablesFromEnv(),
		redis:  os.Getenv("REDIS_ADDR"),
		queue:  os.Getenv("WAITING_ROOM_QUEUE_URL"),
		az:     taskAZ(ctx),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /smoke", s.smoke)
	mux.Handle("GET /metrics", promhttp.Handler())

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{Addr: ":" + port, Handler: instrument(mux), ReadHeaderTimeout: 5 * time.Second}

	go func() {
		logger.Info("listening", "port", port, "az", s.az, "tables", len(s.tables))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("listen", "err", err)
			os.Exit(1)
		}
	}()

	// ECS sends SIGTERM on stop-task; finish in-flight requests, then exit
	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx)
}

// smoke runs every check in parallel and reports them all.
func (s *server) smoke(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	var jobs []func() check
	for env, table := range s.tables {
		jobs = append(jobs, func() check { return s.checkTable(ctx, env, table) })
	}
	jobs = append(jobs,
		func() check { return s.checkRedis(ctx) },
		func() check { return s.checkQueue(ctx) },
	)

	results := make(chan check, len(jobs))
	for _, job := range jobs {
		go func() { results <- job() }()
	}

	checks := make([]check, 0, len(jobs))
	allOK := true
	for range jobs {
		c := <-results
		allOK = allOK && c.OK
		checks = append(checks, c)
	}
	sort.Slice(checks, func(i, j int) bool { return checks[i].Name < checks[j].Name })

	w.Header().Set("Content-Type", "application/json")
	if !allOK {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(map[string]any{"ok": allOK, "az": s.az, "checks": checks})
}

// checkTable confirms the table exists and is ACTIVE.
func (s *server) checkTable(ctx context.Context, env, table string) check {
	start := time.Now()
	out, err := s.ddb.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})
	if err != nil {
		return result("dynamodb "+env, start, err, "")
	}
	status := string(out.Table.TableStatus)
	if status != "ACTIVE" {
		return result("dynamodb "+env, start, fmt.Errorf("table %s is %s", table, status), "")
	}
	return result("dynamodb "+env, start, nil, table)
}

// checkRedis sends a raw PING and expects +PONG, so no Redis client library is needed.
func (s *server) checkRedis(ctx context.Context) check {
	start := time.Now()
	if s.redis == "" {
		return result("redis", start, errors.New("REDIS_ADDR not set"), "")
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", s.redis)
	if err != nil {
		return result("redis", start, err, "")
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))

	if _, err := conn.Write([]byte("PING\r\n")); err != nil {
		return result("redis", start, err, "")
	}
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return result("redis", start, err, "")
	}
	if strings.TrimSpace(reply) != "+PONG" {
		return result("redis", start, fmt.Errorf("unexpected reply %q", reply), "")
	}
	return result("redis", start, nil, s.redis)
}

// checkQueue reads the queue depth, which needs both network access and IAM permission.
func (s *server) checkQueue(ctx context.Context) check {
	start := time.Now()
	if s.queue == "" {
		return result("sqs waiting room", start, errors.New("WAITING_ROOM_QUEUE_URL not set"), "")
	}
	out, err := s.sqs.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(s.queue),
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages},
	})
	if err != nil {
		return result("sqs waiting room", start, err, "")
	}
	depth := out.Attributes[string(sqstypes.QueueAttributeNameApproximateNumberOfMessages)]
	return result("sqs waiting room", start, nil, "messages="+depth)
}

func result(name string, start time.Time, err error, detail string) check {
	c := check{Name: name, OK: err == nil, Millis: float64(time.Since(start).Microseconds()) / 1000, Detail: detail}
	if err != nil {
		c.Detail = err.Error()
	}
	return c
}

// tablesFromEnv collects every env var ending in _TABLE (TABLE_NAME and any others).
func tablesFromEnv() map[string]string {
	tables := map[string]string{}
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		if (k == "TABLE_NAME" || strings.HasSuffix(k, "_TABLE")) && v != "" {
			tables[k] = v
		}
	}
	return tables
}

// taskAZ asks the ECS task metadata endpoint which AZ this task runs in ("local" outside ECS).
// It shows the tasks really are spread across both AZs.
func taskAZ(ctx context.Context) string {
	uri := os.Getenv("ECS_CONTAINER_METADATA_URI_V4")
	if uri == "" {
		return "local"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, uri+"/task", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "unknown"
	}
	defer resp.Body.Close()
	var meta struct {
		AvailabilityZone string `json:"AvailabilityZone"`
	}
	if json.NewDecoder(resp.Body).Decode(&meta) != nil || meta.AvailabilityZone == "" {
		return "unknown"
	}
	return meta.AvailabilityZone
}
