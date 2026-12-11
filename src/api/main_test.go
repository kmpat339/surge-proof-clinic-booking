package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/memstore"
)

// newTestServer runs the real routes on a fresh in-memory store with the demo slots.
func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	s := &server{store: memstore.New(slotstore.DemoSlots(1, slotstore.DefaultTypes, 2))}
	ts := httptest.NewServer(newRouter(s, slog.New(slog.NewJSONHandler(io.Discard, nil))))
	t.Cleanup(ts.Close)
	return ts
}

func post(t *testing.T, url, key string, body any) *http.Response {
	t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// The flow Locust runs: list, hold, a second patient is refused, confirm.
// Then /metrics must show the request and booking counters the dashboard reads.
func TestBookingFlowAndMetrics(t *testing.T) {
	ts := newTestServer(t)

	resp, err := http.Get(ts.URL + "/clinics/clinic-1/slots?type=covid-vaccine")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("list: %v %v", err, resp.Status)
	}
	var slots []slotJSON
	json.NewDecoder(resp.Body).Decode(&slots)
	if len(slots) != 2 {
		t.Fatalf("got %d open slots, want 2", len(slots))
	}

	slot := map[string]string{"clinic_id": "clinic-1", "slot_id": slots[0].SlotID, "patient_id": "p1"}
	resp = post(t, ts.URL+"/holds", "k1", slot)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("hold: %s", resp.Status)
	}
	var receipt holdJSON
	json.NewDecoder(resp.Body).Decode(&receipt)

	slot["patient_id"] = "p2"
	if resp = post(t, ts.URL+"/holds", "k2", slot); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second hold on the same slot: %s, want 409", resp.Status)
	}
	if resp = post(t, ts.URL+"/holds/confirm", "", receipt); resp.StatusCode != http.StatusOK {
		t.Fatalf("confirm: %s", resp.Status)
	}
	http.Get(ts.URL + "/health") // must not be counted

	resp, _ = http.Get(ts.URL + "/metrics")
	body, _ := io.ReadAll(resp.Body)
	m := string(body)
	for _, want := range []string{
		`http_requests_total{endpoint="GET /clinics/:clinic/slots",method="GET",status="200"}`,
		`http_requests_total{endpoint="POST /holds",method="POST",status="201"}`,
		`http_requests_total{endpoint="POST /holds",method="POST",status="409"}`,
		`http_request_duration_seconds_bucket{endpoint="POST /holds/confirm",method="POST"`,
		`booking_operations_total{op="hold",outcome="held"}`,
		`booking_operations_total{op="hold",outcome="slot_taken"}`,
		`booking_operations_total{op="confirm",outcome="booked"}`,
	} {
		if !strings.Contains(m, want) {
			t.Errorf("/metrics is missing %s", want)
		}
	}
	if strings.Contains(m, `endpoint="GET /health"`) {
		t.Error("/health requests are counted; the ALB's checks would skew the numbers")
	}
}

func TestDemoSlotsSize(t *testing.T) {
	if n := len(slotstore.DemoSlots(3, slotstore.DefaultTypes, 8)); n != 48 {
		t.Errorf("default demo data: %d slots, want 48", n)
	}
	if n := len(slotstore.DemoSlots(50, slotstore.DefaultTypes, 10)); n != 1000 {
		t.Errorf("SEED_CLINICS=50 SEED_SLOTS_PER_TYPE=10: %d slots, want 1000", n)
	}
}

func TestEnvInt(t *testing.T) {
	t.Setenv("SEED_CLINICS", "50")
	if got := envInt("SEED_CLINICS", 3); got != 50 {
		t.Errorf("got %d, want 50", got)
	}
	t.Setenv("SEED_CLINICS", "lots")
	if got := envInt("SEED_CLINICS", 3); got != 3 {
		t.Errorf("bad value: got %d, want the default 3", got)
	}
}

// A retried hold: same 201 body for the client (no "replayed" field), counted as
// "duplicate" in /metrics, and both log lines carry request id, patient and outcome.
func TestRetryIsDuplicateAndLogged(t *testing.T) {
	var logs bytes.Buffer
	s := &server{store: memstore.New(slotstore.DemoSlots(1, slotstore.DefaultTypes, 2))}
	ts := httptest.NewServer(newRouter(s, slog.New(slog.NewJSONHandler(&logs, nil))))
	t.Cleanup(ts.Close)

	slot := map[string]string{"clinic_id": "clinic-1", "slot_id": "2026-12-14T09:00", "patient_id": "p1"}
	first := post(t, ts.URL+"/holds", "dup-key", slot)
	retry := post(t, ts.URL+"/holds", "dup-key", slot)
	b1, _ := io.ReadAll(first.Body)
	b2, _ := io.ReadAll(retry.Body)
	if first.StatusCode != 201 || retry.StatusCode != 201 || string(b1) != string(b2) {
		t.Fatalf("retry should get the same 201 body: %d %s / %d %s", first.StatusCode, b1, retry.StatusCode, b2)
	}
	if strings.Contains(strings.ToLower(string(b2)), "replayed") {
		t.Errorf("Replayed must not be sent to clients: %s", b2)
	}
	if id := retry.Header.Get("X-Request-Id"); len(id) != 16 || id == first.Header.Get("X-Request-Id") {
		t.Errorf("each response needs its own 16-character X-Request-Id, got %q and %q", first.Header.Get("X-Request-Id"), id)
	}

	resp, _ := http.Get(ts.URL + "/metrics")
	m, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(m), `booking_operations_total{op="hold",outcome="duplicate"}`) {
		t.Error("/metrics should count the retry as outcome=duplicate")
	}

	// one JSON line per request; the second hold's line must say duplicate
	var lines []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["msg"] == "request" {
			lines = append(lines, m)
		}
	}
	if len(lines) < 2 {
		t.Fatalf("expected 2 request log lines, got %d: %s", len(lines), logs.String())
	}
	want := map[string]any{"patient_id": "p1", "outcome": "duplicate", "idempotency_key": "dup-key", "slot_id": "2026-12-14T09:00"}
	for k, v := range want {
		if lines[1][k] != v {
			t.Errorf("log line field %s = %v, want %v", k, lines[1][k], v)
		}
	}
	if lines[0]["outcome"] != "held" || len(lines[1]["request_id"].(string)) != 16 {
		t.Errorf("first line outcome %v (want held), request_id %v", lines[0]["outcome"], lines[1]["request_id"])
	}
}

// A hold without an Idempotency-Key gets 400 and its log line says bad_request.
func TestBadRequestIsLogged(t *testing.T) {
	var logs bytes.Buffer
	s := &server{store: memstore.New(slotstore.DemoSlots(1, slotstore.DefaultTypes, 2))}
	ts := httptest.NewServer(newRouter(s, slog.New(slog.NewJSONHandler(&logs, nil))))
	t.Cleanup(ts.Close)

	resp := post(t, ts.URL+"/holds", "", map[string]string{"clinic_id": "clinic-1", "slot_id": "2026-12-14T09:00", "patient_id": "p1"})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing key: got %d, want 400", resp.StatusCode)
	}
	if !strings.Contains(logs.String(), `"outcome":"bad_request"`) {
		t.Errorf("log line should have outcome bad_request: %s", logs.String())
	}
}
