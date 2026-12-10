// Command api is the booking service: a stateless HTTP server that lists open
// slots and holds, confirms, and releases them through a slotstore.Store.
package main

import (
	"context"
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
)

// server holds the one thing every handler needs: the slot store.
type server struct {
	store slotstore.Store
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
	logger.Info("slot store ready", "backend", backend)
	s := &server{store: store}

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
	holds.POST("", s.hold)
	holds.POST("/confirm", s.confirm)
	holds.POST("/release", s.release)
	return r
}

// newStore builds the slot store named by the STORE_BACKEND env var:
//   - "memory" (default when unset): in-memory demo slots, for laptops, one server only
//   - "dynamodb": the table in TABLE_NAME (required). DYNAMODB_ENDPOINT, if set,
//     points at DynamoDB Local instead of AWS
//   - "raft": placeholder until the Raft store is wired in (E6)
//
// Output: the store, the backend name (for the startup log), or an error.
func newStore(ctx context.Context) (slotstore.Store, string, error) {
	switch backend := os.Getenv("STORE_BACKEND"); backend {
	case "", "memory":
		// demo size comes from the env, so load tests can ask for more slots (single task only)
		clinics, perType := envInt("SEED_CLINICS", 3), envInt("SEED_SLOTS_PER_TYPE", 8)
		return memstore.New(demoSlots(clinics, perType)), "memory", nil
	case "dynamodb":
		table := os.Getenv("TABLE_NAME")
		if table == "" {
			return nil, "", errors.New("STORE_BACKEND=dynamodb needs TABLE_NAME")
		}
		db, err := dynamostore.NewClient(ctx, os.Getenv("DYNAMODB_ENDPOINT"))
		if err != nil {
			return nil, "", err
		}
		return dynamostore.New(db, table), "dynamodb", nil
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
	default:
		return nil, "", fmt.Errorf("unknown STORE_BACKEND %q (want memory, dynamodb or raft)", backend)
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
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	key := c.GetHeader("Idempotency-Key")
	if key == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing Idempotency-Key header"})
		return
	}
	c.Set("clinic_id", req.ClinicID) // picked up by the request log line
	c.Set("slot_id", req.SlotID)

	h, err := s.store.Hold(c.Request.Context(), req.ClinicID, req.SlotID, req.PatientID, key)
	recordOp("hold", "held", err)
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
	recordOp("confirm", "booked", err)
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
	recordOp("release", "released", err)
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
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return slotstore.Hold{}, false
	}
	c.Set("clinic_id", b.ClinicID)
	c.Set("slot_id", b.SlotID)
	return slotstore.Hold{ClinicID: b.ClinicID, SlotID: b.SlotID, PatientID: b.PatientID, ExpiresAt: b.ExpiresAt}, true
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
// handler runs: method, path, status, latency, and clinic/slot if the handler set them.
func requestLog(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next() // run the handler first, then log its result

		logger.Info("request",
			"method", c.Request.Method,
			"path", c.FullPath(), // route pattern, e.g. /clinics/:clinic/slots
			"status", c.Writer.Status(),
			"latency_ms", float64(time.Since(start).Microseconds())/1000,
			"clinic_id", c.GetString("clinic_id"),
			"slot_id", c.GetString("slot_id"),
			"idempotency_key", c.GetHeader("Idempotency-Key"),
			"error", c.Errors.String(),
		)
	}
}

// demoSlots builds sample slots for the in-memory store: clinics x 2 types, perType
// slots each, every 15 minutes from 9:00 on Dec 14 2026. All start open.
// The defaults (3 clinics, 8 per type = 48 slots) suit a demo; load tests set
// SEED_CLINICS and SEED_SLOTS_PER_TYPE for more (e.g. 50 x 10 = 1,000 slots).
func demoSlots(clinics, perType int) []slotstore.Slot {
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	var slots []slotstore.Slot
	for c := 1; c <= clinics; c++ {
		for t, apptType := range []string{"covid-vaccine", "flu-shot"} {
			for i := 0; i < perType; i++ {
				start := day.Add(time.Duration(t*perType+i) * 15 * time.Minute) // types get different times
				slots = append(slots, slotstore.Slot{
					ClinicID: fmt.Sprintf("clinic-%d", c),
					SlotID:   start.Format("2006-01-02T15:04"), // Go's layout for "YYYY-MM-DDTHH:MM"
					Type:     apptType,
					Start:    start,
					Status:   slotstore.StatusOpen,
				})
			}
		}
	}
	return slots
}

// envInt reads a positive whole number from the environment, or returns def.
func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}
