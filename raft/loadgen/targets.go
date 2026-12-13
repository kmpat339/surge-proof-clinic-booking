package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/client"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore/memstore"
)

// Target is a store the load generator can drive and seed.
type Target interface {
	slotstore.Store
	Name() string
	// Seed creates the dataset's slots (open). Seeding the same dataset twice
	// may fail; use a new RunID per run.
	Seed(ctx context.Context, d Dataset) error
}

// ---------------------------------------------------------------- raft

// RaftTarget drives the Raft cluster through the Raft client.
type RaftTarget struct {
	*client.Client
	// OneHoldPerPatient is applied when seeding. Off by default: the DynamoDB
	// store does not enforce it, and E6 compares like with like.
	OneHoldPerPatient bool
}

// NewRaftTarget connects to the Raft nodes' API addresses.
func NewRaftTarget(nodes []string) (*RaftTarget, error) {
	return NewRaftTargetProtocol(nodes, client.ProtocolAuto)
}

// NewRaftTargetProtocol is NewRaftTarget with a choice of wire protocol
// (client.ProtocolAuto = binary where offered, client.ProtocolHTTP).
func NewRaftTargetProtocol(nodes []string, protocol string) (*RaftTarget, error) {
	// Shed requests come back as "busy" instead of being retried inside the
	// client, so the report shows how much the leader shed.
	c, err := client.New(client.Config{Nodes: nodes, Protocol: protocol, NoRetryBusy: true})
	if err != nil {
		return nil, err
	}
	return &RaftTarget{Client: c}, nil
}

func (t *RaftTarget) Name() string { return "raft" }

func (t *RaftTarget) Seed(ctx context.Context, d Dataset) error {
	if err := t.SetPolicy(ctx, t.OneHoldPerPatient); err != nil {
		return fmt.Errorf("set policy: %w", err)
	}
	var req wire.SeedRequest
	for _, s := range d.Slots() {
		req.Slots = append(req.Slots, wire.Slot{ClinicID: s.ClinicID, SlotID: s.SlotID, Type: s.Type, Start: s.Start})
	}
	return t.Client.Seed(ctx, req)
}

// ---------------------------------------------------------------- memory

// MemTarget is Khush's in-memory store inside the load generator process: a
// smoke test of the load generator itself, with no network at all.
type MemTarget struct{ *memstore.Store }

// NewMemTarget creates an empty in-memory store (seeded by Seed).
func NewMemTarget() *MemTarget { return &MemTarget{} }

func (t *MemTarget) Name() string { return "memory" }

func (t *MemTarget) Seed(_ context.Context, d Dataset) error {
	t.Store = memstore.New(d.Slots())
	return nil
}

// ---------------------------------------------------------------- booking API

// APITarget drives the booking API (src/api) over HTTP, so a run measures the
// whole service path: HTTP, the API server, and whichever store
// STORE_BACKEND selects. The API cannot create slots, so seed the store it
// uses with a store target first (loadgen seed -target raft|dynamodb).
type APITarget struct {
	base string
	hc   *http.Client
}

// NewAPITarget points at the API's base URL (e.g. the ALB address).
func NewAPITarget(base string) *APITarget {
	if !strings.HasPrefix(base, "http") {
		base = "http://" + base
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns, tr.MaxIdleConnsPerHost = 2048, 2048
	return &APITarget{base: strings.TrimRight(base, "/"), hc: &http.Client{Transport: tr}}
}

func (t *APITarget) Name() string { return "api" }

func (t *APITarget) Seed(context.Context, Dataset) error {
	return errors.New("the booking API cannot create slots: seed its store directly (loadgen seed -target raft|dynamodb)")
}

type apiHold struct {
	ClinicID  string    `json:"clinic_id"`
	SlotID    string    `json:"slot_id"`
	PatientID string    `json:"patient_id"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

func (t *APITarget) call(ctx context.Context, method, path string, body any, key string, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, t.base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := t.hc.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", errAPIUnknown, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("%w: %v", errAPIUnknown, err)
	}
	if resp.StatusCode < 300 {
		if out != nil {
			return json.Unmarshal(b, out)
		}
		return nil
	}
	var eb struct {
		Error string `json:"error"`
	}
	json.Unmarshal(b, &eb)
	switch eb.Error {
	case "slot_not_found":
		return slotstore.ErrNotFound
	case "slot_taken":
		return slotstore.ErrSlotTaken
	case "patient_has_hold":
		return slotstore.ErrPatientHasHold
	case "hold_expired":
		return slotstore.ErrHoldExpired
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("%w: HTTP %d %s", errAPIUnknown, resp.StatusCode, eb.Error)
	}
	return fmt.Errorf("api: HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(b)))
}

// errAPIUnknown marks failures where the request may have been applied.
var errAPIUnknown = errors.New("api: outcome unknown")

func (t *APITarget) Hold(ctx context.Context, clinicID, slotID, patientID, key string) (slotstore.Hold, error) {
	var out apiHold
	err := t.call(ctx, http.MethodPost, "/holds", apiHold{ClinicID: clinicID, SlotID: slotID, PatientID: patientID}, key, &out)
	return slotstore.Hold{ClinicID: out.ClinicID, SlotID: out.SlotID, PatientID: out.PatientID, ExpiresAt: out.ExpiresAt}, err
}

func (t *APITarget) Confirm(ctx context.Context, h slotstore.Hold) error {
	return t.call(ctx, http.MethodPost, "/holds/confirm", apiHold{h.ClinicID, h.SlotID, h.PatientID, h.ExpiresAt}, "", nil)
}

func (t *APITarget) Release(ctx context.Context, h slotstore.Hold) error {
	return t.call(ctx, http.MethodPost, "/holds/release", apiHold{h.ClinicID, h.SlotID, h.PatientID, h.ExpiresAt}, "", nil)
}

func (t *APITarget) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	var out []struct {
		ClinicID string    `json:"clinic_id"`
		SlotID   string    `json:"slot_id"`
		Type     string    `json:"type"`
		Start    time.Time `json:"start"`
	}
	path := "/clinics/" + url.PathEscape(clinicID) + "/slots?type=" + url.QueryEscape(apptType)
	if err := t.call(ctx, http.MethodGet, path, nil, "", &out); err != nil {
		return nil, err
	}
	slots := make([]slotstore.Slot, len(out))
	for i, s := range out {
		slots[i] = slotstore.Slot{ClinicID: s.ClinicID, SlotID: s.SlotID, Type: s.Type, Start: s.Start, Status: slotstore.StatusOpen}
	}
	return slots, nil
}

// unknownChecks recognize "the request may or may not have been applied"
// errors from each target.
var unknownChecks = []func(error) bool{
	func(err error) bool { return errors.Is(err, client.ErrUnavailable) },
	func(err error) bool { return errors.Is(err, errAPIUnknown) },
}

// RegisterUnknown adds a target-specific "outcome unknown" check. Call it
// from an init function, before any run starts.
func RegisterUnknown(f func(error) bool) { unknownChecks = append(unknownChecks, f) }

// IsUnknown reports whether err leaves the request's outcome unknown.
func IsUnknown(err error) bool {
	for _, f := range unknownChecks {
		if f(err) {
			return true
		}
	}
	return false
}
