// Package server is the HTTP API of one Raft slot-store node. Booking calls
// only succeed on the leader; any other node answers 421 not_leader with the
// leader's address so the client can go straight there.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/metrics"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/replica"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// Server serves one node.
type Server struct {
	rep      *replica.Replica   // group 0 (the only group without Multi-Raft)
	reps     []*replica.Replica // one per Raft group
	apiAddrs map[string]string  // node ID -> its client API address (host:port)
	// Timeout bounds each booking request. A request that times out has an
	// unknown outcome (503 retry); the client retries with the same key.
	Timeout time.Duration
	// Drops, if set, reports messages the Raft transport dropped (for /status).
	Drops func() uint64
	// Core, if set, adds the Raft core's fsync and commit timings to /metrics.
	Core *CoreMetrics
	// Admin, if set, enables the fault-injection endpoints (experiments only).
	Admin Admin
	// BinAddr, if set, is the address of this node's binary-protocol listener
	// as clients should dial it (shown in /status so clients can find it).
	BinAddr string

	httpReqs *metrics.CounterVec
	httpLat  *metrics.HistogramVec

	binMu    sync.Mutex
	binLn    net.Listener
	binConns map[net.Conn]struct{}
}

// Admin injects faults into this node for experiments R1-R3.
type Admin interface {
	Crash()                 // stop at once, with no clean shutdown (like kill -9)
	Isolate(peers []string) // drop Raft traffic to and from these peers
	Heal()                  // undo Isolate
	// Transfer hands leadership to `to` ("" = best follower) and returns once
	// this node is no longer leader.
	Transfer(ctx context.Context, to string) error
	// Fault replaces this node's gray-failure faults (an empty request clears
	// them; Heal clears them too).
	Fault(req wire.FaultRequest) error
}

// New creates the server for a replica. apiAddrs lets non-leaders tell
// clients where the leader's API is.
func New(rep *replica.Replica, apiAddrs map[string]string) *Server {
	return NewGroups([]*replica.Replica{rep}, apiAddrs)
}

// NewGroups creates the server for a node that runs several Raft groups
// (Multi-Raft): reps[g] is group g. Each request goes to the group that owns
// its clinic (wire.GroupOf).
func NewGroups(reps []*replica.Replica, apiAddrs map[string]string) *Server {
	reqs, lat := newHTTPMetrics()
	return &Server{rep: reps[0], reps: reps, apiAddrs: apiAddrs, Timeout: 5 * time.Second, httpReqs: reqs, httpLat: lat}
}

// repFor returns the replica of the group that owns clinic.
func (s *Server) repFor(clinic string) *replica.Replica {
	return s.reps[wire.GroupOf(clinic, len(s.reps))]
}

// repForHold returns the group a hold, confirm or release goes to (the
// patient's share for an escrowed pool; see wire.RouteGroup).
func (s *Server) repForHold(clinic, slot, patient string) *replica.Replica {
	return s.reps[wire.RouteGroup(clinic, slot, patient, len(s.reps))]
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	route := func(pattern string, h http.HandlerFunc) { mux.HandleFunc(pattern, s.instrument(pattern, h)) }
	route("POST "+wire.PathHold, s.hold)
	route("POST "+wire.PathConfirm, s.receipt(booking.CmdConfirm, "booked"))
	route("POST "+wire.PathRelease, s.receipt(booking.CmdRelease, "released"))
	route("GET "+wire.PathSlots, s.slots)
	route("POST "+wire.PathSeed, s.seed)
	route("POST "+wire.PathPolicy, s.policy)
	route("GET "+wire.PathStatus, s.status)
	route("GET "+wire.PathExport, s.export)
	route("POST "+wire.PathEscrow, s.escrow)
	route("GET "+wire.PathEscrow, s.escrowState)
	// Not counted in http_requests_total (scrapes and health checks are noise).
	mux.Handle("GET "+wire.PathMetrics, s.registry().Handler())
	if s.Admin != nil {
		mux.HandleFunc("POST "+wire.PathAdminCrash, func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusAccepted, wire.OK{Status: "crashing"})
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			go func() {
				time.Sleep(20 * time.Millisecond) // let the reply reach the caller
				s.Admin.Crash()
			}()
		})
		mux.HandleFunc("POST "+wire.PathAdminIsolate, func(w http.ResponseWriter, r *http.Request) {
			var req wire.IsolateRequest
			if !readJSON(w, r, &req) {
				return
			}
			s.Admin.Isolate(req.Peers)
			writeJSON(w, http.StatusOK, wire.OK{Status: "isolated"})
		})
		mux.HandleFunc("POST "+wire.PathAdminHeal, func(w http.ResponseWriter, _ *http.Request) {
			s.Admin.Heal()
			writeJSON(w, http.StatusOK, wire.OK{Status: "healed"})
		})
		mux.HandleFunc("POST "+wire.PathAdminFault, func(w http.ResponseWriter, r *http.Request) {
			var req wire.FaultRequest
			if !readJSON(w, r, &req) {
				return
			}
			if err := s.Admin.Fault(req); err != nil {
				s.fail(w, errBad(err.Error()))
				return
			}
			writeJSON(w, http.StatusOK, wire.OK{Status: "faults set"})
		})
		mux.HandleFunc("POST "+wire.PathAdminTransfer, func(w http.ResponseWriter, r *http.Request) {
			var req wire.TransferRequest
			if !readJSON(w, r, &req) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			if err := s.Admin.Transfer(ctx, req.To); err != nil {
				s.fail(w, err)
				return
			}
			writeJSON(w, http.StatusOK, wire.OK{Status: "transferred"})
		})
	}
	mux.HandleFunc("GET "+wire.PathHealth, func(w http.ResponseWriter, _ *http.Request) {
		// Cheap and local: the process is up. Leadership is in /status.
		writeJSON(w, http.StatusOK, wire.OK{Status: "ok"})
	})
	return mux
}

func (s *Server) ctx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), s.Timeout)
}

func (s *Server) hold(w http.ResponseWriter, r *http.Request) {
	var req wire.HoldRequest
	if !readJSON(w, r, &req) {
		return
	}
	if req.ClinicID == "" || req.SlotID == "" || req.PatientID == "" || req.IdempotencyKey == "" {
		s.fail(w, errBad("clinic_id, slot_id, patient_id and idempotency_key are required"))
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	h, err := s.repForHold(req.ClinicID, req.SlotID, req.PatientID).Hold(ctx, req.ClinicID, req.SlotID, req.PatientID, req.IdempotencyKey)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, wire.Receipt{ClinicID: h.ClinicID, SlotID: h.SlotID,
		PatientID: h.PatientID, ExpiresAt: h.ExpiresAt, Replayed: h.Replayed})
}

func (s *Server) receipt(t booking.CmdType, okStatus string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var rc wire.Receipt
		if !readJSON(w, r, &rc) {
			return
		}
		if rc.ClinicID == "" || rc.SlotID == "" || rc.PatientID == "" {
			s.fail(w, errBad("clinic_id, slot_id and patient_id are required"))
			return
		}
		ctx, cancel := s.ctx(r)
		defer cancel()
		h := slotstore.Hold{ClinicID: rc.ClinicID, SlotID: rc.SlotID, PatientID: rc.PatientID, ExpiresAt: rc.ExpiresAt}
		var err error
		if t == booking.CmdConfirm {
			err = s.repForHold(rc.ClinicID, rc.SlotID, rc.PatientID).Confirm(ctx, h)
		} else {
			err = s.repForHold(rc.ClinicID, rc.SlotID, rc.PatientID).Release(ctx, h)
		}
		if err != nil {
			s.fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, wire.OK{Status: okStatus})
	}
}

func (s *Server) slots(w http.ResponseWriter, r *http.Request) {
	clinic, typ := r.URL.Query().Get("clinic"), r.URL.Query().Get("type")
	if clinic == "" || typ == "" {
		s.fail(w, errBad("clinic and type query parameters are required"))
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	open, err := s.repFor(clinic).ListOpenView(ctx, clinic, typ)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]wire.Slot, len(open))
	for i, sl := range open {
		out[i] = wire.Slot{ClinicID: sl.ClinicID, SlotID: sl.SlotID, Type: sl.Type, Start: sl.Start}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) seed(w http.ResponseWriter, r *http.Request) {
	var req wire.SeedRequest
	if !readJSON(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute) // seeding can be large
	defer cancel()
	// Each clinic belongs to one group; seed every group's share there.
	parts := map[int][]slotstore.Slot{}
	for _, sl := range req.Slots {
		g := wire.GroupOf(sl.ClinicID, len(s.reps))
		parts[g] = append(parts[g], slotstore.Slot{ClinicID: sl.ClinicID, SlotID: sl.SlotID, Type: sl.Type, Start: sl.Start})
	}
	for g, slots := range parts {
		if err := s.reps[g].SeedSlots(ctx, slots); err != nil {
			s.fail(w, err)
			return
		}
	}
	for _, p := range req.Pools {
		if err := s.repFor(p.ClinicID).SeedPool(ctx, p.ClinicID, p.PoolID, p.Type, p.Start, p.Total); err != nil {
			s.fail(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, wire.OK{Status: "seeded"})
}

func (s *Server) policy(w http.ResponseWriter, r *http.Request) {
	var req wire.PolicyRequest
	if !readJSON(w, r, &req) {
		return
	}
	var bits uint32
	if req.OneHoldPerPatient {
		bits |= booking.PolicyOneHoldPerPatient
	}
	if req.Group < 0 || req.Group >= len(s.reps) {
		s.fail(w, errBad(fmt.Sprintf("group %d does not exist (%d groups)", req.Group, len(s.reps))))
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	if err := s.reps[req.Group].SetPolicy(ctx, bits); err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, wire.OK{Status: "updated"})
}

func (s *Server) status(w http.ResponseWriter, _ *http.Request) {
	st := s.rep.Node().Status()
	bs := s.rep.Stats()
	out := wire.Status{
		ID: st.ID, Role: st.Role.String(), Term: st.Term, Leader: st.Leader, LeaderAddr: s.apiAddrs[st.Leader],
		Commit: st.Commit, LastIndex: st.LastIndex, Applied: s.rep.FSM().Applied(),
		LeaseValid: st.LeaseValid(time.Now()), CommittedInTerm: st.CommittedInTerm, Elections: st.Elections, LeaderChanges: st.LeaderChanges,
		Batches: bs.Batches, Commands: bs.Commands, FastRejects: bs.FastRejects, FastReplays: bs.FastReplays,
		InflightWaits: bs.Waits, LeaseReads: bs.LeaseReads, ReadIndexReads: bs.ReadIndexReads,
		SnapshotIndex: st.SnapshotIndex, SnapshotsSent: st.SnapshotsSent, SnapshotsInstalled: st.SnapshotsInstalled,
		SnapshotsTaken: bs.Snapshots, TransferringTo: st.TransferringTo, LeaderTransfers: st.LeaderTransfers,
		BinAddr: s.BinAddr, Shed: bs.Shed,
	}
	out.GroupCount = len(s.reps)
	if len(s.reps) > 1 {
		now := time.Now()
		for g, rep := range s.reps {
			gs := rep.Node().Status()
			out.Groups = append(out.Groups, wire.GroupStatus{Group: g, Role: gs.Role.String(), Term: gs.Term,
				Leader: gs.Leader, LeaderAddr: s.apiAddrs[gs.Leader], Commit: gs.Commit,
				Applied: rep.FSM().Applied(), LeaseValid: gs.LeaseValid(now)})
		}
	}
	if s.Drops != nil {
		out.TransportDrops = s.Drops()
	}
	if err := s.rep.ApplyError(); err != nil {
		out.StateMachineErr = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

// export returns this node's full state (whatever it has applied). The check
// script reads it after a run; comparing all three nodes' exports also shows
// the replicas agree.
func (s *Server) export(w http.ResponseWriter, _ *http.Request) {
	dumps := make([]booking.Dump, len(s.reps))
	for g, rep := range s.reps {
		dumps[g] = rep.FSM().Export()
	}
	writeJSON(w, http.StatusOK, booking.MergeDumps(dumps))
}

// ---------------------------------------------------------------- errors

type badRequest struct{ msg string }

func (e badRequest) Error() string { return e.msg }

func errBad(msg string) error { return badRequest{msg} }

// fail maps any error to a wire error code and HTTP status.
func (s *Server) fail(w http.ResponseWriter, err error) {
	body := s.errorBody(err)
	writeJSON(w, wire.HTTPStatus(body.Error), body)
}

// errorBody maps an error to the API's error code (shared by HTTP and the
// binary protocol).
func (s *Server) errorBody(err error) wire.ErrorBody {
	body := wire.ErrorBody{Error: wire.CodeInternal, Message: err.Error()}
	var nl *core.NotLeaderError
	var bad badRequest
	switch {
	case errors.As(err, &bad), errors.Is(err, booking.ErrBadRequest):
		body.Error = wire.CodeBadRequest
	case errors.Is(err, slotstore.ErrSlotTaken):
		body.Error = wire.CodeSlotTaken
	case errors.Is(err, slotstore.ErrPatientHasHold):
		body.Error = wire.CodePatientHasHold
	case errors.Is(err, slotstore.ErrNotFound):
		body.Error = wire.CodeNotFound
	case errors.Is(err, slotstore.ErrHoldExpired):
		body.Error = wire.CodeHoldExpired
	case errors.Is(err, replica.ErrBusy):
		body.Error = wire.CodeBusy
	case errors.As(err, &nl):
		body.Error, body.Leader, body.LeaderAddr = wire.CodeNotLeader, nl.Leader, s.apiAddrs[nl.Leader]
	case replica.IsRetryable(err), errors.Is(err, context.Canceled):
		body.Error = wire.CodeRetry
	}
	if body.Error != wire.CodeInternal {
		body.Message = "" // the code says it all
	}
	return body
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<20)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, wire.ErrorBody{Error: wire.CodeBadRequest, Message: err.Error()})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// escrow applies one escrow step in one group (see booking/escrow.go).
func (s *Server) escrow(w http.ResponseWriter, r *http.Request) {
	var req wire.EscrowRequest
	if !readJSON(w, r, &req) {
		return
	}
	if req.Group < 0 || req.Group >= len(s.reps) || req.Clinic == "" || req.Pool == "" {
		s.fail(w, errBad("escrow needs a valid group, clinic_id and pool_id"))
		return
	}
	cmd, err := EscrowCommand(req)
	if err != nil {
		s.fail(w, err)
		return
	}
	ctx, cancel := s.ctx(r)
	defer cancel()
	if err := s.reps[req.Group].Escrow(ctx, cmd); err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, wire.OK{Status: "ok"})
}

// escrowState reports every group's escrow shares and pending transfers as
// this node's replicas see them.
func (s *Server) escrowState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, EscrowView(s.reps))
}

// EscrowView reads the escrow state of every group from local replicas.
func EscrowView(reps []*replica.Replica) []wire.EscrowGroup {
	out := make([]wire.EscrowGroup, len(reps))
	for g, rep := range reps {
		shares, outgoing := rep.FSM().EscrowState()
		out[g] = wire.EscrowGroup{Group: g, Shares: []wire.EscrowShare{}, Outgoing: []wire.EscrowTransfer{}}
		for _, sh := range shares {
			out[g].Shares = append(out[g].Shares, wire.EscrowShare{Clinic: sh.Clinic, Pool: sh.Pool, Total: sh.Total, Remaining: sh.Remaining})
		}
		for _, t := range outgoing {
			out[g].Outgoing = append(out[g].Outgoing, wire.EscrowTransfer{ID: t.ID, Clinic: t.Clinic, Pool: t.Pool, Doses: t.Doses, Target: t.Target})
		}
	}
	return out
}

// EscrowCommand turns an escrow request into its log command.
func EscrowCommand(req wire.EscrowRequest) (booking.Command, error) {
	cmd := booking.Command{Clinic: req.Clinic, ID: req.Pool, Total: req.Doses, IdemKey: req.Transfer,
		Patient: strconv.Itoa(req.Target), ApptTyp: req.Type, Start: req.Start}
	switch req.Op {
	case "seed":
		cmd.Type = booking.CmdSeedPool
	case "debit":
		cmd.Type = booking.CmdEscrowDebit
	case "credit":
		cmd.Type = booking.CmdEscrowCredit
	case "settle":
		cmd.Type = booking.CmdEscrowSettle
	default:
		return cmd, errBad("op must be seed, debit, credit or settle")
	}
	if req.Op != "seed" && req.Transfer == "" {
		return cmd, errBad("transfer id required")
	}
	return cmd, nil
}
