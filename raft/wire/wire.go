// Package wire defines the HTTP/JSON API between the Raft slot store's nodes
// and its clients: request and response bodies, error codes, and their HTTP
// statuses. The server (raft/server) and the client (raft/client) both use it,
// so the two sides cannot drift apart.
package wire

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

// Paths.
const (
	PathHold    = "/v1/hold"
	PathConfirm = "/v1/confirm"
	PathRelease = "/v1/release"
	PathSlots   = "/v1/slots" // GET ?clinic=...&type=...
	PathSeed    = "/v1/seed"
	PathPolicy  = "/v1/policy"
	PathStatus  = "/status"
	PathExport  = "/export"
	PathHealth  = "/health"
	PathEscrow  = "/v1/escrow" // POST: one escrow step; GET: escrow state
	PathMetrics = "/metrics"

	// Admin endpoints for fault injection (only with raftnode -admin).
	PathAdminCrash   = "/admin/crash"   // exit immediately, like kill -9
	PathAdminIsolate = "/admin/isolate" // body IsolateRequest: cut Raft traffic to/from these peers
	PathAdminHeal    = "/admin/heal"    // undo isolate
	// PathAdminTransfer hands leadership to another node (body TransferRequest).
	// Not admin-only in spirit (it is how planned restarts avoid an election),
	// but it changes the cluster, so it sits with the admin endpoints.
	PathAdminTransfer = "/admin/transfer"
	// PathAdminFault sets this node's gray-failure faults (body FaultRequest):
	// slow or lossy links, one-way cuts, a slow disk, a busy CPU, a skewed
	// clock. Each call replaces the previous faults; heal clears them.
	PathAdminFault = "/admin/fault"
)

// FaultRequest is the body of POST /admin/fault. Durations are Go durations
// ("50ms"). An empty request clears every fault.
type FaultRequest struct {
	// Links degrades this node's Raft links, by peer ID. Delay, jitter and
	// loss apply to what this node sends; set the peer too for both ways.
	Links map[string]LinkFault `json:"links,omitempty"`
	// FsyncDelay is added to every WAL fsync (a fail-slow disk), every group.
	FsyncDelay string `json:"fsync_delay,omitempty"`
	// CPUBurn keeps this many goroutines spinning (a busy or throttled CPU).
	CPUBurn int `json:"cpu_burn,omitempty"`
	// ClockOffset shifts the wall clock this node stamps hold times with when
	// it leads (leases use the monotonic clock and are not affected).
	ClockOffset string `json:"clock_offset,omitempty"`
}

// LinkFault degrades one Raft link (see core.LinkFault).
type LinkFault struct {
	Delay   string  `json:"delay,omitempty"`
	Jitter  string  `json:"jitter,omitempty"`
	Loss    float64 `json:"loss,omitempty"`     // share of messages dropped
	DropOut bool    `json:"drop_out,omitempty"` // send nothing to the peer
	DropIn  bool    `json:"drop_in,omitempty"`  // ignore the peer
}

// TransferRequest is the body of POST /admin/transfer. To="" lets the
// leader pick its most up-to-date follower.
type TransferRequest struct {
	To string `json:"to"`
}

// IsolateRequest is the body of POST /admin/isolate.
type IsolateRequest struct {
	Peers []string `json:"peers"`
}

// HoldRequest is the body of POST /v1/hold.
type HoldRequest struct {
	ClinicID       string `json:"clinic_id"`
	SlotID         string `json:"slot_id"` // a slot ID, or a dose pool ID (holds one dose)
	PatientID      string `json:"patient_id"`
	IdempotencyKey string `json:"idempotency_key"`
}

// Receipt is a hold receipt: returned by hold, sent back to confirm/release.
// ExpiresAt may be omitted on confirm/release; if sent, it must name the hold.
type Receipt struct {
	ClinicID  string    `json:"clinic_id"`
	SlotID    string    `json:"slot_id"`
	PatientID string    `json:"patient_id"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	// Replayed: this answered a retry with the original receipt and changed
	// nothing (for the booking API's metrics; the API never shows it).
	Replayed bool `json:"replayed,omitempty"`
}

// Slot is one open slot (or a dose pool with doses left).
type Slot struct {
	ClinicID string    `json:"clinic_id"`
	SlotID   string    `json:"slot_id"`
	Type     string    `json:"type"`
	Start    time.Time `json:"start"`
}

// Pool describes a dose pool to seed.
type Pool struct {
	ClinicID string    `json:"clinic_id"`
	PoolID   string    `json:"pool_id"`
	Type     string    `json:"type"`
	Start    time.Time `json:"start"`
	Total    uint32    `json:"total"`
}

// SeedRequest is the body of POST /v1/seed.
type SeedRequest struct {
	Slots []Slot `json:"slots"`
	Pools []Pool `json:"pools"`
}

// PolicyRequest is the body of POST /v1/policy. With several Raft groups the
// policy is set per group (the client sends it to each group's leader).
type PolicyRequest struct {
	OneHoldPerPatient bool `json:"one_hold_per_patient"`
	Group             int  `json:"group,omitempty"`
}

// GroupStatus is one Raft group's state on a node (Multi-Raft).
type GroupStatus struct {
	Group      int    `json:"group"`
	Role       string `json:"role"`
	Term       uint64 `json:"term"`
	Leader     string `json:"leader"`
	LeaderAddr string `json:"leader_addr,omitempty"`
	Commit     uint64 `json:"commit"`
	Applied    uint64 `json:"applied"`
	LeaseValid bool   `json:"lease_valid"`
}

// RouteGroup is the group a hold, confirm or release goes to. Normally the
// clinic's group; for an escrowed dose pool (ID starting "escrow-", split
// into one share per group) the patient's share, so each patient always
// lands in the same group and the groups hand out doses in parallel.
func RouteGroup(clinic, slot, patient string, groups int) int {
	if groups <= 1 || !strings.HasPrefix(slot, "escrow-") {
		return GroupOf(clinic, groups)
	}
	return GroupOf(clinic+"/"+slot+"/"+patient, groups)
}

// EscrowRequest is the body of POST /v1/escrow: one escrow step in one group
// (Op: seed, debit, credit or settle). The rebalancer and Seed send these.
type EscrowRequest struct {
	Op       string    `json:"op"`
	Group    int       `json:"group"`
	Clinic   string    `json:"clinic_id"`
	Pool     string    `json:"pool_id"`
	Type     string    `json:"type,omitempty"`
	Start    time.Time `json:"start,omitempty"`
	Doses    uint32    `json:"doses,omitempty"`
	Transfer string    `json:"transfer,omitempty"`
	Target   int       `json:"target,omitempty"`
}

// EscrowShare and EscrowTransfer describe escrow state (GET /v1/escrow).
type EscrowShare struct {
	Clinic    string `json:"clinic_id"`
	Pool      string `json:"pool_id"`
	Total     uint32 `json:"total"`
	Remaining uint32 `json:"remaining"`
}

type EscrowTransfer struct {
	ID     string `json:"id"`
	Clinic string `json:"clinic_id"`
	Pool   string `json:"pool_id"`
	Doses  uint32 `json:"doses"`
	Target int    `json:"target"`
}

// EscrowGroup is one group's escrow state on the node that answered (its own
// replica: possibly a little behind the group's leader).
type EscrowGroup struct {
	Group    int              `json:"group"`
	Shares   []EscrowShare    `json:"shares"`
	Outgoing []EscrowTransfer `json:"outgoing"`
}

// GroupOf is the Raft group that owns a clinic: every slot and dose pool of a
// clinic lives in one group, so each operation touches exactly one group and
// the whole history stays linearizable (linearizability is per object).
func GroupOf(clinic string, groups int) int {
	if groups <= 1 {
		return 0
	}
	h := uint32(2166136261) // FNV-1a
	for i := 0; i < len(clinic); i++ {
		h ^= uint32(clinic[i])
		h *= 16777619
	}
	return int(h % uint32(groups))
}

// OK is the body of a successful confirm/release/seed/policy.
type OK struct {
	Status string `json:"status"`
}

// Status is the body of GET /status.
type Status struct {
	ID         string `json:"id"`
	Role       string `json:"role"`
	Term       uint64 `json:"term"`
	Leader     string `json:"leader"`
	LeaderAddr string `json:"leader_addr,omitempty"`
	Commit     uint64 `json:"commit"`
	LastIndex  uint64 `json:"last_index"`
	Applied    uint64 `json:"applied"`
	LeaseValid bool   `json:"lease_valid"`
	// CommittedInTerm: a leader that has committed an entry of its own term
	// (it can serve writes and reads).
	CommittedInTerm bool   `json:"committed_in_term,omitempty"`
	Elections       uint64 `json:"elections"`
	LeaderChanges   uint64 `json:"leader_changes"`
	Batches         uint64 `json:"batches"`
	Commands        uint64 `json:"commands"`
	FastRejects     uint64 `json:"fast_rejects"`
	FastReplays     uint64 `json:"fast_replays"`
	InflightWaits   uint64 `json:"inflight_waits"`
	LeaseReads      uint64 `json:"lease_reads"`
	ReadIndexReads  uint64 `json:"read_index_reads"`
	TransportDrops  uint64 `json:"transport_drops"`
	// Snapshots: the newest snapshot's index, how many this node sent as
	// leader and installed as follower, and how many it took itself.
	SnapshotIndex      uint64 `json:"snapshot_index"`
	SnapshotsSent      uint64 `json:"snapshots_sent"`
	SnapshotsInstalled uint64 `json:"snapshots_installed"`
	SnapshotsTaken     uint64 `json:"snapshots_taken"`
	TransferringTo     string `json:"transferring_to,omitempty"`
	LeaderTransfers    uint64 `json:"leader_transfers"`
	// BinAddr is where this node serves the binary protocol ("" = off).
	BinAddr string `json:"bin_addr,omitempty"`
	// Shed counts requests refused by admission control (answered "busy").
	Shed uint64 `json:"shed"`
	// Multi-Raft: how many Raft groups the cluster runs, and each group's
	// state on this node. The fields above describe group 0.
	GroupCount      int           `json:"group_count"`
	Groups          []GroupStatus `json:"groups,omitempty"`
	StateMachineErr string        `json:"state_machine_error,omitempty"`
}

// Error codes in ErrorBody.Error.
const (
	CodeSlotTaken      = "slot_taken"
	CodePatientHasHold = "patient_has_hold"
	CodeNotFound       = "not_found"
	CodeHoldExpired    = "hold_expired"
	CodeNotLeader      = "not_leader" // retry on Leader / LeaderAddr
	CodeRetry          = "retry"      // outcome unknown; retry with the same idempotency key
	CodeBadRequest     = "bad_request"
	CodeBusy           = "busy" // leader shedding load: NOT applied; retry after a pause
	CodeInternal       = "internal"
)

// ErrorBody is the body of every non-2xx response.
type ErrorBody struct {
	Error      string `json:"error"`
	Message    string `json:"message,omitempty"`
	Leader     string `json:"leader,omitempty"`
	LeaderAddr string `json:"leader_addr,omitempty"`
}

// HTTPStatus maps an error code to its HTTP status.
func HTTPStatus(code string) int {
	switch code {
	case CodeSlotTaken, CodePatientHasHold:
		return http.StatusConflict // 409
	case CodeNotFound:
		return http.StatusNotFound // 404
	case CodeHoldExpired:
		return http.StatusGone // 410
	case CodeNotLeader:
		return http.StatusMisdirectedRequest // 421: right request, wrong server
	case CodeRetry:
		return http.StatusServiceUnavailable // 503
	case CodeBadRequest:
		return http.StatusBadRequest // 400
	case CodeBusy:
		return http.StatusTooManyRequests // 429
	}
	return http.StatusInternalServerError
}

// ParsePeers parses "n1=host:port,n2=host:port" into a map.
func ParsePeers(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("bad peer %q, want id=host:port", part)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("peer %q listed twice", id)
		}
		out[id] = addr
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no peers in %q", s)
	}
	return out, nil
}

// PeerIDs returns the IDs of a peer map in sorted order.
func PeerIDs(m map[string]string) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
