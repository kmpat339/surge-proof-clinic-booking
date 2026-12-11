package main

import (
	"errors"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Prometheus scrapes GET /metrics on every task (infra/deploy-contract.md). These are
// the names the Grafana dashboard reads; it adds the task id, AZ and code revision
// itself, so nothing here needs to know which task it runs in.
var (
	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP requests by method, route and status.",
	}, []string{"method", "endpoint", "status"})

	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency by method and route.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"method", "endpoint"})

	// bookingOps counts what happened to each hold, confirm and release. slot_taken is
	// a double-booking the store prevented (E2).
	bookingOps = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "booking_operations_total",
		Help: "Booking operations by operation and outcome.",
	}, []string{"op", "outcome"})
)

// metrics is middleware that counts every request and times it. /health (the ALB asks
// every few seconds) and /metrics (Prometheus) are left out so they don't skew the numbers.
func metrics() gin.HandlerFunc {
	return func(c *gin.Context) {
		if p := c.Request.URL.Path; p == "/health" || p == "/metrics" {
			c.Next()
			return
		}
		start := time.Now()
		c.Next() // run the handler first, then record its result

		// the route pattern ("POST /holds"), never the raw path, so there are few label values
		endpoint := c.FullPath()
		if endpoint == "" {
			endpoint = "unmatched"
		}
		endpoint = c.Request.Method + " " + endpoint
		httpRequests.WithLabelValues(c.Request.Method, endpoint, strconv.Itoa(c.Writer.Status())).Inc()
		httpDuration.WithLabelValues(c.Request.Method, endpoint).Observe(time.Since(start).Seconds())
	}
}

// recordOp counts one hold/confirm/release. ok is the outcome when err is nil
// ("held", "duplicate", "booked" or "released").
// Output: the outcome name, so the request log line can show it too.
func recordOp(op, ok string, err error) string {
	o := outcome(ok, err)
	bookingOps.WithLabelValues(op, o).Inc()
	return o
}

// outcome names a store result the same way for every store, like writeErr does.
func outcome(ok string, err error) string {
	switch {
	case err == nil:
		return ok
	case errors.Is(err, slotstore.ErrSlotTaken):
		return "slot_taken"
	case errors.Is(err, slotstore.ErrPatientHasHold):
		return "patient_has_hold"
	case errors.Is(err, slotstore.ErrHoldExpired):
		return "hold_expired"
	case errors.Is(err, slotstore.ErrNotFound):
		return "not_found"
	default:
		return "error"
	}
}
