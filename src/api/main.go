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
	"time"

	"github.com/gin-gonic/gin"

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

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), requestLog(logger)) // recover from panics, then log every request

	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/clinics/:clinic/slots", s.listOpen)

	// all hold routes live in one group, so a waiting-room check can be added
	// in one place later with holds.Use(...)
	holds := r.Group("/holds")
	holds.POST("", s.hold)
	holds.POST("/confirm", s.confirm)
	holds.POST("/release", s.release)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	logger.Info("booking service starting", "port", port)
	if err := r.Run(":" + port); err != nil {
		logger.Error("server stopped", "err", err)
		os.Exit(1)
	}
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
		return memstore.New(demoSlots()), "memory", nil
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
		// placeholder: Nishit's Raft client (a slotstore.Store that talks to the
		// Raft nodes) gets plugged in here for E6
		return nil, "", errors.New("STORE_BACKEND=raft: Raft store not wired in yet")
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
	if err := s.store.Confirm(c.Request.Context(), h); err != nil {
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
	if err := s.store.Release(c.Request.Context(), h); err != nil {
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

// demoSlots builds sample slots for the in-memory store: 3 clinics x 2 types,
// 8 slots each, every 15 minutes from 9:00 on Dec 14 2026. All start open.
func demoSlots() []slotstore.Slot {
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	var slots []slotstore.Slot
	for c := 1; c <= 3; c++ {
		for t, apptType := range []string{"covid-vaccine", "flu-shot"} {
			for i := 0; i < 8; i++ {
				start := day.Add(time.Duration(t*8+i) * 15 * time.Minute) // types get different times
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
