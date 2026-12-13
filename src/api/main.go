// Command api is the booking service: a stateless HTTP server that lists open
// slots and holds, confirms, and releases them through a slotstore.Store.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/dynamostore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/memstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/pgstore"
)

// server holds the one thing every handler needs: the slot store.
// wr is nil when waiting room is off
type server struct {
	store slotstore.Store
	wr	*waitingRoom
}

// holdJSON is the one JSON shape for holds: the body of POST /holds, the
// receipt it returns, and the body of confirm/release. expires_at is only
// filled in on the receipt (for the client to show). The server ignores it on
// input, because the store checks the real expiry itself.
type holdJSON struct {
	ClinicID  string    `json:"clinic_id" binding:"required"`
	SlotID    string    `json:"slot_id" binding:"required"`
	PatientID string    `json:"patient_id" binding:"required"`
	ExpiresAt time.Time `json:"expires_at"`
}

// slotJSON is one open slot as JSON. Status uses FHIR's word "free" for open.
type slotJSON struct {
	ClinicID string    `json:"clinic_id"`
	SlotID   string    `json:"slot_id"`
	Type     string    `json:"type"`
	Start    time.Time `json:"start"`
	Status   string    `json:"status"`
}

func main() {
	// one JSON log line per request goes to stdout (CloudWatch picks it up on ECS)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// pick the slot store from STORE_BACKEND; stop right away if it's misconfigured
	store, backend, err := newStore(context.Background())
	if err != nil {
		logger.Error("can't set up slot store", "err", err)
		os.Exit(1)
	}
	ttl := time.Duration(envInt("CACHE_TTL_MS", 0)) * time.Millisecond
	store, cacheMode := withCache(store, os.Getenv("REDIS_ADDR"), ttl)
	logger.Info("slot store ready", "backend", backend, "cache", cacheMode)
	
	wr, err := newWaitingRoom(context.Background())
	if err != nil {
		logger.Error("can't set up waiting room", "err", err)
		os.Exit(1)
	} 
	logger.Info("waiting room", "enabled", wr != nil )
	s := &server{store: store, wr: wr}


	r := newRouter(s, logger)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{Addr: ":" + port, Handler: r, ReadHeaderTimeout: 5 * time.Second}

	// ECS sends SIGTERM when it stops a task (deploys, scale-in, E5 faults). Stop taking
	// new connections and let in-flight requests finish, instead of dropping them.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	go func() {
		logger.Info("booking service starting", "port", port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server stopped", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down: finishing in-flight requests")
	// 20 s, under ECS's 30 s stop timeout, so the task exits on its own before SIGKILL
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown", "err", err)
	}
}

// newRouter wires the routes. Kept apart from main so tests can call it.
func newRouter(s *server, logger *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), requestLog(logger), metrics()) // recover from panics, log and count every request

	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/clinics/:clinic/slots", s.listOpen)

	// all hold routes live in one group, so a waiting-room check can be added
	// in one place later with holds.Use(...)
	holds := r.Group("/holds")
	// if waiting room is on
	if s.wr != nil {
		r.POST("/join", s.wr.join)
		r.GET("/status", s.wr.status)
		holds.Use(s.wr.requireAdmitted)
	}
	holds.POST("", s.hold)
	holds.POST("/confirm", s.confirm)
	holds.POST("/release", s.release)
	return r
}

// newStore builds the slot store named by the STORE_BACKEND env var:
//   - "memory" (default when unset): in-memory demo slots, for laptops, one server only
//   - "dynamodb": the table in TABLE_NAME (required). DYNAMODB_ENDPOINT, if set,
//     points at DynamoDB Local instead of AWS. HOLD_MODE picks E2's hold approach
//   - "raft": the Raft store (E6); RAFT_NODES lists the nodes' API addresses
//   - "postgres": the managed-SQL baseline (E6; Aurora/RDS PostgreSQL);
//     DATABASE_URL is required, PG_MAX_CONNS sizes the pool (default 64)
//
// Output: the store, a description for the startup log, or an error.
func newStore(ctx context.Context) (slotstore.Store, string, error) {
	switch backend := os.Getenv("STORE_BACKEND"); backend {
	case "", "memory":
		// E2's naive/lock modes only exist for DynamoDB; refuse them here so a run
		// can't silently use the normal hold while claiming to test another mode
		if mode := os.Getenv("HOLD_MODE"); mode != "" && mode != "conditional" {
			return nil, "", fmt.Errorf("HOLD_MODE=%s needs STORE_BACKEND=dynamodb", mode)
		}
		// demo size comes from the env, so load tests can ask for more slots (single task only)
		clinics, perType := envInt("SEED_CLINICS", 3), envInt("SEED_SLOTS_PER_TYPE", 8)
		return memstore.New(slotstore.DemoSlots(clinics, slotstore.DefaultTypes, perType)), "memory", nil
	case "dynamodb":
		table := os.Getenv("TABLE_NAME")
		if table == "" {
			return nil, "", errors.New("STORE_BACKEND=dynamodb needs TABLE_NAME")
		}
		db, err := dynamostore.NewClient(ctx, os.Getenv("DYNAMODB_ENDPOINT"))
		if err != nil {
			return nil, "", err
		}
		store, mode, err := withHoldMode(dynamostore.New(db, table))
		if err != nil {
			return nil, "", err
		}
		return store, "dynamodb, hold_mode=" + mode, nil
	case "raft":
		// Nishit's Raft store (E6): a client that finds the Raft leader, follows
		// redirects, and retries unknown outcomes with the same idempotency key.
		// RAFT_NODES lists each node's API address, e.g. "10.0.1.10:7000,10.0.2.10:7000,10.0.3.10:7000".
		nodes := client.ParseNodes(os.Getenv("RAFT_NODES"))
		if len(nodes) == 0 {
			return nil, "", errors.New("STORE_BACKEND=raft needs RAFT_NODES (the Raft nodes' API addresses, comma-separated)")
		}
		rc, err := client.New(client.Config{Nodes: nodes})
		if err != nil {
			return nil, "", err
		}
		return rc, "raft", nil
	case "postgres":
		if mode := os.Getenv("HOLD_MODE"); mode != "" && mode != "conditional" {
			return nil, "", fmt.Errorf("HOLD_MODE=%s needs STORE_BACKEND=dynamodb", mode)
		}
		url := os.Getenv("DATABASE_URL")
		if url == "" {
			return nil, "", errors.New("STORE_BACKEND=postgres needs DATABASE_URL")
		}
		pg, err := pgstore.Open(url, envInt("PG_MAX_CONNS", 64))
		if err != nil {
			return nil, "", err
		}
		if err := pg.EnsureSchema(ctx); err != nil {
			return nil, "", fmt.Errorf("postgres schema: %w", err)
		}
		return pg, "postgres", nil
	default:
		return nil, "", fmt.Errorf("unknown STORE_BACKEND %q (want memory, dynamodb, raft or postgres)", backend)
	}
}

// listOpen handles GET /clinics/:clinic/slots?type=covid-vaccine.
// Output: 200 with a JSON list of open slots (may be []), 400 if type is missing.
func (s *server) listOpen(c *gin.Context) {
	clinicID := c.Param("clinic")
	apptType := c.Query("type")
	if apptType == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing ?type= query parameter"})
		return
	}

	slots, err := s.store.ListOpen(c.Request.Context(), clinicID, apptType)
	if err != nil {
		writeErr(c, err)
		return
	}

	// convert store slots to their JSON shape
	out := make([]slotJSON, 0, len(slots))
	for _, sl := range slots {
		out = append(out, slotJSON{ClinicID: sl.ClinicID, SlotID: sl.SlotID, Type: sl.Type, Start: sl.Start, Status: "free"})
	}
	c.JSON(http.StatusOK, out)
}

// hold handles POST /holds with body {clinic_id, slot_id, patient_id} and an
// Idempotency-Key header (a new random ID per click, reused only on retries).
// Output: 201 with the hold receipt, 400 bad input, 404 no such slot, 409 slot taken.
func (s *server) hold(c *gin.Context) {
	var req holdJSON
	if err := c.ShouldBindJSON(&req); err != nil { // parse JSON + check the required fields
		badRequest(c, err.Error())
		return
	}
	key := c.GetHeader("Idempotency-Key")
	if key == "" {
		badRequest(c, "missing Idempotency-Key header")
		return
	}
	c.Set("clinic_id", req.ClinicID) // picked up by the request log line
	c.Set("slot_id", req.SlotID)
	c.Set("patient_id", req.PatientID)

	h, err := s.store.Hold(c.Request.Context(), req.ClinicID, req.SlotID, req.PatientID, key)
	ok := "held"
	if err == nil && h.Replayed {
		ok = "duplicate" // a retry the store recognized; nothing new was held
	}
	c.Set("outcome", recordOp("hold", ok, err))
	if err != nil {
		writeErr(c, err)
		return
	}
	c.JSON(http.StatusCreated, holdJSON{ClinicID: h.ClinicID, SlotID: h.SlotID, PatientID: h.PatientID, ExpiresAt: h.ExpiresAt})
}

// confirm handles POST /holds/confirm with the hold receipt as the body.
// Output: 200 {"status":"booked"}, 400 bad input, 410 hold expired or not yours.
// Confirming again after success also returns 200, so retries are safe.
func (s *server) confirm(c *gin.Context) {
	h, ok := bindHold(c)
	if !ok {
		return
	}
	err := s.store.Confirm(c.Request.Context(), h)
	c.Set("outcome", recordOp("confirm", "booked", err)) // a repeated confirm also counts as booked
	if err != nil {
		writeErr(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "booked"})
}

// release handles POST /holds/release with the hold receipt as the body.
// Output: 200 {"status":"released"}, 400 bad input, 410 no live hold to release.
func (s *server) release(c *gin.Context) {
	h, ok := bindHold(c)
	if !ok {
		return
	}
	err := s.store.Release(c.Request.Context(), h)
	c.Set("outcome", recordOp("release", "released", err))
	if err != nil {
		writeErr(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "released"})
}

// bindHold reads a hold receipt from the JSON body.
// Output: the receipt and true, or writes a 400 and returns false.
func bindHold(c *gin.Context) (slotstore.Hold, bool) {
	var b holdJSON
	if err := c.ShouldBindJSON(&b); err != nil {
		badRequest(c, err.Error())
		return slotstore.Hold{}, false
	}
	c.Set("clinic_id", b.ClinicID)
	c.Set("slot_id", b.SlotID)
	c.Set("patient_id", b.PatientID)
	return slotstore.Hold{ClinicID: b.ClinicID, SlotID: b.SlotID, PatientID: b.PatientID, ExpiresAt: b.ExpiresAt}, true
}

// badRequest answers a hold/confirm/release with bad input: 400 with the reason,
// and outcome "bad_request" on the log line. It is not counted in
// booking_operations_total, since the request never reached the store.
func badRequest(c *gin.Context, reason string) {
	c.Set("outcome", "bad_request")
	c.JSON(http.StatusBadRequest, gin.H{"error": reason})
}

// writeErr turns a store error into an HTTP status and a short error code.
// errors.Is works the same for every store, since they all return the shared errors.
func writeErr(c *gin.Context, err error) {
	switch {
	case errors.Is(err, slotstore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "slot_not_found"})
	case errors.Is(err, slotstore.ErrSlotTaken):
		c.JSON(http.StatusConflict, gin.H{"error": "slot_taken"})
	case errors.Is(err, slotstore.ErrPatientHasHold):
		c.JSON(http.StatusConflict, gin.H{"error": "patient_has_hold"})
	case errors.Is(err, slotstore.ErrHoldExpired):
		c.JSON(http.StatusGone, gin.H{"error": "hold_expired"}) // 410 = it existed but is gone
	case errors.Is(err, client.ErrUnavailable):
		// Raft store: no majority answered in time, so the outcome is unknown.
		// 503 = retry later (safe with the same Idempotency-Key), not a server bug.
		c.Error(err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unavailable"})
	default:
		c.Error(err) // keep the real error for the log line
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal"})
	}
}

// requestLog is middleware that writes one JSON line per request after the
// handler runs: request id, method, path, status, latency, and the clinic,
// slot, patient, idempotency key and outcome when the handler set them.
// The request id is also sent back in the X-Request-Id header, so a client's
// error can be matched to this line in CloudWatch.
func requestLog(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		id := newRequestID()
		c.Header("X-Request-Id", id) // set before the handler writes the response
		c.Next()                     // run the handler first, then log its result

		logger.Info("request",
			"request_id", id,
			"method", c.Request.Method,
			"path", c.FullPath(), // route pattern, e.g. /clinics/:clinic/slots
			"status", c.Writer.Status(),
			"latency_ms", float64(time.Since(start).Microseconds())/1000,
			"clinic_id", c.GetString("clinic_id"),
			"slot_id", c.GetString("slot_id"),
			"patient_id", c.GetString("patient_id"),
			"idempotency_key", c.GetHeader("Idempotency-Key"),
			"outcome", c.GetString("outcome"), // held, duplicate, slot_taken, booked, ... (empty for list/health)
			"error", c.Errors.String(),
		)
	}
}

// newRequestID returns 16 random hex characters, e.g. "9f2c41d0a7b3e655".
func newRequestID() string {
	b := make([]byte, 8)
	rand.Read(b) // crypto/rand; since Go 1.24 it never returns an error (it stops the program instead), so the error is ignored
	return hex.EncodeToString(b)
}

// envInt reads a positive whole number from the environment, or returns def.
func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}
