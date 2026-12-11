// Package client is the booking service's connection to the Raft slot store.
// Client implements slotstore.Store over HTTP, so the booking API can switch
// between DynamoDB and Raft with STORE_BACKEND and nothing else changes.
//
// What the client handles so callers don't have to:
//   - Finding the leader: requests go to the last known leader. A non-leader
//     answers 421 with the leader's address; the client updates its cache and
//     goes there.
//   - Unknown outcomes: a timeout, a dropped connection or a 503 means the
//     request may or may not have taken effect. The client retries the SAME
//     request (same idempotency key), which is safe: a hold that already
//     committed comes back with its original receipt instead of holding again.
//   - Backoff: retries wait an exponentially growing, jittered time, so after
//     a leader crash thousands of clients don't hammer the new leader in step.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

var _ slotstore.Store = (*Client)(nil)

// ErrUnavailable means no node gave a definite answer before the deadline
// (e.g. no majority is reachable). The request's outcome is unknown.
var ErrUnavailable = errors.New("raft client: store unavailable, outcome unknown")

// ErrBusy means the leader shed the request under overload. It was NOT
// applied. Returned only with Config.NoRetryBusy; otherwise the client backs
// off and retries until MaxRetryTime.
var ErrBusy = errors.New("raft client: store overloaded, request not applied")

// Config configures a client.
type Config struct {
	// Nodes are the API addresses of the cluster's nodes ("host:port" or a URL).
	Nodes []string
	// AttemptTimeout bounds one HTTP attempt. Default 2s.
	AttemptTimeout time.Duration
	// MaxRetryTime bounds all attempts of one call when ctx has no deadline. Default 10s.
	MaxRetryTime time.Duration
	// BackoffBase and BackoffMax shape retry waits. Defaults 20ms and 500ms.
	BackoffBase, BackoffMax time.Duration
	// HTTPClient overrides the HTTP client (default: keep-alive, many idle conns).
	HTTPClient *http.Client
	// Protocol for holds, confirms, releases and lists: ProtocolAuto (the
	// default) uses the binary protocol with every node that offers it and
	// HTTP otherwise; ProtocolHTTP always uses HTTP/JSON.
	Protocol string
	// NoRetryBusy returns ErrBusy at once when the leader sheds a request,
	// instead of backing off and retrying (load generators use this to count
	// shed requests; real clients should retry).
	NoRetryBusy bool
}

// Protocols for Config.Protocol.
const (
	ProtocolAuto = ""
	ProtocolHTTP = "http"
)

// Stats counts what the client did; useful for E6 (how much retrying a
// failure caused).
type Stats struct {
	Calls, Attempts, Redirects, Retries uint64
	BinAttempts                         uint64 // attempts that used the binary protocol
}

// Client talks to a Raft slot-store cluster. Safe for concurrent use.
type Client struct {
	cfg   Config
	nodes []string // base URLs
	hc    *http.Client

	mu      sync.Mutex
	leaders map[int]string // group -> base URL of its last known leader
	next    int            // round-robin position when a leader is unknown
	groups  int            // Raft groups in the cluster (0 = not asked yet)

	calls, attempts, redirects, retries atomic.Uint64

	// binary protocol (binary.go)
	binMu       sync.Mutex
	binAddrs    map[string]string   // API base URL -> binary address ("" = none)
	binPools    map[string]*binPool // API base URL -> connections
	binID       atomic.Uint64
	binAttempts atomic.Uint64
}

// New creates a client.
func New(cfg Config) (*Client, error) {
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("raft client: no nodes configured")
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 2 * time.Second
	}
	if cfg.MaxRetryTime == 0 {
		cfg.MaxRetryTime = 10 * time.Second
	}
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 20 * time.Millisecond
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 500 * time.Millisecond
	}
	c := &Client{cfg: cfg, hc: cfg.HTTPClient, leaders: map[int]string{},
		binAddrs: map[string]string{}, binPools: map[string]*binPool{}}
	for _, n := range cfg.Nodes {
		c.nodes = append(c.nodes, baseURL(n))
	}
	if c.hc == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConns = 1024
		tr.MaxIdleConnsPerHost = 512 // one booking task sends many concurrent requests to the leader
		c.hc = &http.Client{Transport: tr}
	}
	return c, nil
}

// ParseNodes parses "host:port,host:port" or "id=host:port,..." (the RAFT_NODES
// / API_PEERS format) into node addresses.
func ParseNodes(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, addr, ok := strings.Cut(p, "="); ok && !strings.Contains(p, "://") {
			p = addr
		}
		out = append(out, p)
	}
	return out
}

func baseURL(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + addr
}

// Stats returns the client's counters.
func (c *Client) Stats() Stats {
	return Stats{Calls: c.calls.Load(), Attempts: c.attempts.Load(), Redirects: c.redirects.Load(),
		Retries: c.retries.Load(), BinAttempts: c.binAttempts.Load()}
}

// Leader returns the base URL of group 0's last known leader ("" if unknown).
func (c *Client) Leader() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaders[0]
}

// groupCount returns how many Raft groups the cluster runs (Multi-Raft),
// asking a node the first time. If no node answers it assumes 1 and asks
// again next time.
func (c *Client) groupCount(ctx context.Context) int {
	c.mu.Lock()
	n := c.groups
	c.mu.Unlock()
	if n > 0 {
		return n
	}
	for _, node := range c.nodes {
		sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		st, err := c.NodeStatus(sctx, node)
		cancel()
		if err == nil {
			n = max(st.GroupCount, 1)
			c.mu.Lock()
			c.groups = n
			c.mu.Unlock()
			return n
		}
	}
	return 1
}

// groupOf is the group that owns clinic.
func (c *Client) groupOf(ctx context.Context, clinic string) int {
	return wire.GroupOf(clinic, c.groupCount(ctx))
}

// ---------------------------------------------------------------- slotstore.Store

// Hold reserves a slot, or one dose if slotID names a dose pool.
func (c *Client) Hold(ctx context.Context, clinicID, slotID, patientID, idempotencyKey string) (slotstore.Hold, error) {
	var rc wire.Receipt
	ambiguous, err := c.do(ctx, request{group: wire.RouteGroup(clinicID, slotID, patientID, c.groupCount(ctx)), method: http.MethodPost, path: wire.PathHold,
		body: wire.HoldRequest{ClinicID: clinicID, SlotID: slotID, PatientID: patientID, IdempotencyKey: idempotencyKey}, out: &rc,
		bin:   &wire.BinRequest{Op: wire.BinHold, ClinicID: clinicID, SlotID: slotID, PatientID: patientID, IdempotencyKey: idempotencyKey},
		binOK: func(r *wire.BinResponse) { rc = r.Receipt }})
	if err != nil {
		return slotstore.Hold{}, err
	}
	// Replayed only if the caller itself retried: a replay of an attempt
	// this call made (its reply was lost) is still this call's first write.
	return slotstore.Hold{ClinicID: rc.ClinicID, SlotID: rc.SlotID, PatientID: rc.PatientID, ExpiresAt: rc.ExpiresAt,
		Replayed: rc.Replayed && !ambiguous}, nil
}

// Confirm turns a live hold into a booking (safe to retry).
func (c *Client) Confirm(ctx context.Context, h slotstore.Hold) error {
	r := receiptRequest(wire.PathConfirm, wire.BinConfirm, h)
	r.group = wire.RouteGroup(h.ClinicID, h.SlotID, h.PatientID, c.groupCount(ctx))
	_, err := c.do(ctx, r)
	return err
}

// Release gives a held slot back early. If an earlier attempt's outcome was
// unknown and the retry finds the hold gone, the release did its job (the
// patient no longer holds the slot), so it reports success.
func (c *Client) Release(ctx context.Context, h slotstore.Hold) error {
	r := receiptRequest(wire.PathRelease, wire.BinRelease, h)
	r.group = wire.RouteGroup(h.ClinicID, h.SlotID, h.PatientID, c.groupCount(ctx))
	ambiguous, err := c.do(ctx, r)
	if ambiguous && errors.Is(err, slotstore.ErrHoldExpired) {
		return nil
	}
	return err
}

// ListOpen returns open slots (linearizable read on the leader).
func (c *Client) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	var out []wire.Slot
	q := url.Values{"clinic": {clinicID}, "type": {apptType}}
	if _, err := c.do(ctx, request{group: c.groupOf(ctx, clinicID), method: http.MethodGet, path: wire.PathSlots + "?" + q.Encode(), out: &out,
		bin:   &wire.BinRequest{Op: wire.BinList, ClinicID: clinicID, Type: apptType},
		binOK: func(r *wire.BinResponse) { out = r.Slots }}); err != nil {
		return nil, err
	}
	slots := make([]slotstore.Slot, len(out))
	for i, s := range out {
		slots[i] = slotstore.Slot{ClinicID: s.ClinicID, SlotID: s.SlotID, Type: s.Type, Start: s.Start, Status: slotstore.StatusOpen}
	}
	return slots, nil
}

// ---------------------------------------------------------------- admin

// Seed creates slots and dose pools, in chunks so huge seeds don't time out.
// With several Raft groups each clinic's share goes to its group's leader.
func (c *Client) Seed(ctx context.Context, req wire.SeedRequest) error {
	n := c.groupCount(ctx)
	slots := make([][]wire.Slot, n)
	for _, s := range req.Slots {
		g := wire.GroupOf(s.ClinicID, n)
		slots[g] = append(slots[g], s)
	}
	const chunk = 2000
	for g := range slots {
		for i := 0; i < len(slots[g]); i += chunk {
			part := wire.SeedRequest{Slots: slots[g][i:min(i+chunk, len(slots[g]))]}
			if _, err := c.do(ctx, request{group: g, method: http.MethodPost, path: wire.PathSeed, body: part}); err != nil {
				return err
			}
		}
	}
	for _, p := range req.Pools {
		if n > 1 && booking.IsEscrow(p.PoolID) {
			// Escrow: one share per group, the doses split as evenly as possible.
			for g := 0; g < n; g++ {
				share := p.Total / uint32(n)
				if uint32(g) < p.Total%uint32(n) {
					share++
				}
				if err := c.Escrow(ctx, wire.EscrowRequest{Op: "seed", Group: g, Clinic: p.ClinicID, Pool: p.PoolID,
					Type: p.Type, Start: p.Start, Doses: share}); err != nil {
					return err
				}
			}
			continue
		}
		g := wire.GroupOf(p.ClinicID, n)
		if _, err := c.do(ctx, request{group: g, method: http.MethodPost, path: wire.PathSeed, body: wire.SeedRequest{Pools: []wire.Pool{p}}}); err != nil {
			return err
		}
	}
	return nil
}

// Escrow sends one escrow step to its group's leader (seeding a share, or a
// rebalancer's debit, credit or settle; see booking/escrow.go).
func (c *Client) Escrow(ctx context.Context, req wire.EscrowRequest) error {
	_, err := c.do(ctx, request{group: req.Group, method: http.MethodPost, path: wire.PathEscrow, body: req})
	return err
}

// SetPolicy sets store-wide rules (replicated through the log of every group).
func (c *Client) SetPolicy(ctx context.Context, oneHoldPerPatient bool) error {
	for g := 0; g < c.groupCount(ctx); g++ {
		if _, err := c.do(ctx, request{group: g, method: http.MethodPost, path: wire.PathPolicy,
			body: wire.PolicyRequest{OneHoldPerPatient: oneHoldPerPatient, Group: g}}); err != nil {
			return err
		}
	}
	return nil
}

// NodeStatus asks one specific node for its status (no leader routing).
func (c *Client) NodeStatus(ctx context.Context, node string) (wire.Status, error) {
	var st wire.Status
	err := c.getOne(ctx, baseURL(node)+wire.PathStatus, &st)
	return st, err
}

// NodeExport fetches one node's full state (what it has applied).
func (c *Client) NodeExport(ctx context.Context, node string) (booking.Dump, error) {
	var d booking.Dump
	err := c.getOne(ctx, baseURL(node)+wire.PathExport, &d)
	return d, err
}

func (c *Client) getOne(ctx context.Context, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// ---------------------------------------------------------------- request loop

func receipt(h slotstore.Hold) wire.Receipt {
	return wire.Receipt{ClinicID: h.ClinicID, SlotID: h.SlotID, PatientID: h.PatientID, ExpiresAt: h.ExpiresAt}
}

func receiptRequest(path string, op uint8, h slotstore.Hold) request {
	return request{method: http.MethodPost, path: path, body: receipt(h),
		bin: &wire.BinRequest{Op: op, ClinicID: h.ClinicID, SlotID: h.SlotID, PatientID: h.PatientID, ExpiresAt: h.ExpiresAt}}
}

// request is one call: its HTTP form, and (for the hot operations) its
// binary form with a function that takes the binary answer.
type request struct {
	group        int // Raft group that owns the request's clinic
	method, path string
	body, out    any
	bin          *wire.BinRequest
	binOK        func(*wire.BinResponse)
}

// do sends one request, following leader redirects and retrying unknown
// outcomes until it gets a definite answer, ctx ends, or MaxRetryTime passes.
// ambiguous reports whether some earlier attempt's outcome was unknown.
func (c *Client) do(ctx context.Context, r request) (ambiguous bool, err error) {
	method, path, body, out := r.method, r.path, r.body, r.out
	c.calls.Add(1)
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.MaxRetryTime)
		defer cancel()
	}
	var payload []byte
	if body != nil {
		if payload, err = json.Marshal(body); err != nil {
			return false, err
		}
	}
	backoff := c.cfg.BackoffBase
	var lastErr error = ErrUnavailable
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			c.retries.Add(1)
		}
		target := c.pickTarget(r.group)
		var status int
		var eb wire.ErrorBody
		var aerr error
		if addr := ""; r.bin != nil {
			if addr = c.binAddrFor(ctx, target); addr != "" {
				status, eb, aerr = c.attemptBin(ctx, target, addr, r.bin, r.binOK)
			}
			if addr == "" {
				status, eb, aerr = c.attempt(ctx, method, target+path, payload, out)
			}
		} else {
			status, eb, aerr = c.attempt(ctx, method, target+path, payload, out)
		}
		switch {
		case aerr == nil && status < 300:
			c.setLeader(r.group, target)
			return ambiguous, nil

		case aerr == nil && eb.Error == wire.CodeNotLeader:
			c.redirects.Add(1)
			if eb.LeaderAddr != "" {
				c.setLeader(r.group, baseURL(eb.LeaderAddr))
				continue // go straight to the leader, no wait
			}
			c.forgetLeader(r.group, target) // election in progress: wait and look around
			lastErr = ErrUnavailable

		case aerr == nil && eb.Error == wire.CodeRetry:
			ambiguous = true // proposed, but the node can't tell whether it committed
			lastErr = ErrUnavailable

		case aerr == nil && eb.Error == wire.CodeBusy:
			// Shed by admission control: definitely not applied.
			if c.cfg.NoRetryBusy {
				return ambiguous, ErrBusy
			}
			lastErr = fmt.Errorf("%w (overloaded)", ErrUnavailable)

		case aerr == nil:
			return ambiguous, toError(status, eb) // a definite answer

		default:
			// Network error or attempt timeout: the request may have been applied.
			if ctx.Err() != nil {
				return true, fmt.Errorf("%w: %v", ErrUnavailable, ctx.Err())
			}
			ambiguous = true
			c.forgetLeader(r.group, target)
			lastErr = fmt.Errorf("%w: %v", ErrUnavailable, aerr)
		}

		// Full-jitter exponential backoff.
		wait := time.Duration(rand.Int63n(int64(backoff) + 1))
		if backoff *= 2; backoff > c.cfg.BackoffMax {
			backoff = c.cfg.BackoffMax
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ambiguous, lastErr
		}
	}
}

// attempt performs one HTTP exchange. aerr is non-nil only for transport
// failures (no HTTP status was received).
func (c *Client) attempt(ctx context.Context, method, u string, payload []byte, out any) (int, wire.ErrorBody, error) {
	c.attempts.Add(1)
	actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
	defer cancel()
	var rd io.Reader
	if payload != nil {
		rd = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(actx, method, u, rd)
	if err != nil {
		return 0, wire.ErrorBody{}, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, wire.ErrorBody{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, wire.ErrorBody{}, err // connection cut mid-reply: outcome unknown
	}
	if resp.StatusCode < 300 {
		if out != nil && len(b) > 0 {
			if err := json.Unmarshal(b, out); err != nil {
				return 0, wire.ErrorBody{}, fmt.Errorf("decode reply: %w", err)
			}
		}
		return resp.StatusCode, wire.ErrorBody{}, nil
	}
	var eb wire.ErrorBody
	if json.Unmarshal(b, &eb) != nil || eb.Error == "" {
		eb.Error = wire.CodeInternal
		eb.Message = strings.TrimSpace(string(b))
	}
	return resp.StatusCode, eb, nil
}

func toError(status int, eb wire.ErrorBody) error {
	switch eb.Error {
	case wire.CodeSlotTaken:
		return slotstore.ErrSlotTaken
	case wire.CodePatientHasHold:
		return slotstore.ErrPatientHasHold
	case wire.CodeNotFound:
		return slotstore.ErrNotFound
	case wire.CodeHoldExpired:
		return slotstore.ErrHoldExpired
	case wire.CodeBadRequest:
		return fmt.Errorf("%w: %s", booking.ErrBadRequest, eb.Message)
	}
	return fmt.Errorf("raft client: HTTP %d %s: %s", status, eb.Error, eb.Message)
}

// ---------------------------------------------------------------- leader cache

func (c *Client) pickTarget(group int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l := c.leaders[group]; l != "" {
		return l
	}
	t := c.nodes[c.next%len(c.nodes)]
	c.next++
	return t
}

func (c *Client) setLeader(group int, u string) {
	c.mu.Lock()
	c.leaders[group] = u
	c.mu.Unlock()
}

// forgetLeader drops a group's cached leader if it is the node that just
// failed, so the next attempt tries another node.
func (c *Client) forgetLeader(group int, failed string) {
	c.mu.Lock()
	if c.leaders[group] == failed {
		delete(c.leaders, group)
	}
	c.mu.Unlock()
}
