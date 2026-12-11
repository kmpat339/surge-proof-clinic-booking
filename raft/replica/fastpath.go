package replica

import (
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
)

// inflight counts holds on one key that are in the log but not applied yet.
// changed is closed (and replaced) every time one of them finishes, waking up
// requests that were waiting to see the outcome.
type inflight struct {
	n       int
	changed chan struct{}
}

// fastPath decides a Hold on the leader without consensus when it can.
//
//   - decided=true: res is final (a rejection, or a stored answer for a retry).
//   - wait!=nil: a conflicting hold is in flight; wait on it, then call again
//     (keys[0] then names the key being waited on, for admission control).
//   - otherwise: the hold must go through the log; keys are now registered as
//     in flight and are released when its batch finishes.
//
// Why a fast answer is linearizable:
//  1. The lease guarantees no other leader exists, so nobody else can have
//     accepted a write we don't know about.
//  2. Every write already ANSWERED to a client is in our state machine: this
//     leader replies only after applying, and every earlier leader's answered
//     writes are at or before our no-op (TermStart), which we require applied.
//     Writes committed but not yet applied have not been answered, so they are
//     concurrent with this request and may be ordered after it.
//  3. A rejection or a replay changes no state, so answering it is a read.
//     Granting a hold changes state and always goes through the log.
//  4. The lease is checked again AFTER reading state. If it is still valid,
//     the read happened while no other leader could exist, even if this
//     goroutine was paused in between (or a leadership transfer started).
func (r *Replica) fastPath(cmd booking.Command) (res booking.Result, decided, replay bool, wait <-chan struct{}, keys []string) {
	s := r.node.Status()
	if !s.LeaseValid(time.Now()) || r.fsm.Applied() < s.TermStart {
		return booking.Result{}, false, false, nil, nil // can't trust local state: use the log
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	pc := r.fsm.PrecheckHold(cmd, r.cfg.Clock().UTC())
	if pc.Decided && !stillLeased(r.node.Status(), s.Term) {
		return booking.Result{}, false, false, nil, nil // lease ran out while we read: use the log
	}
	if pc.Decided {
		if pc.Replay {
			r.fastReplays.Add(1)
		} else {
			r.fastRejects.Add(1)
		}
		return pc.Result, true, pc.Replay, nil, nil
	}

	idemKey := ""
	if cmd.IdemKey != "" {
		idemKey = "i:" + cmd.Patient + "\x00" + cmd.IdemKey
		// The same request (a client retry) is already in flight: wait for its
		// answer instead of logging a duplicate.
		if inf := r.inflight[idemKey]; inf != nil {
			return booking.Result{}, false, false, inf.changed, []string{idemKey}
		}
	}
	slotKey := "k:" + cmd.Clinic + "/" + cmd.ID
	if inf := r.inflight[slotKey]; inf != nil {
		// Slot: any in-flight hold will win it (or fail and free it).
		// Pool: in-flight holds will use up to n doses.
		if !pc.Pool || inf.n >= int(pc.Available) {
			return booking.Result{}, false, false, inf.changed, []string{slotKey}
		}
	}
	keys = []string{slotKey}
	if idemKey != "" {
		keys = append(keys, idemKey)
	}
	for _, k := range keys {
		inf := r.inflight[k]
		if inf == nil {
			inf = &inflight{changed: make(chan struct{})}
			r.inflight[k] = inf
		}
		inf.n++
	}
	return booking.Result{}, false, false, nil, keys
}

// releaseKeysLocked marks a request's in-flight keys as finished and wakes
// anyone waiting on them. Caller holds r.mu.
func (r *Replica) releaseKeysLocked(id uint64) {
	keys, ok := r.reqKeys[id]
	if !ok {
		return
	}
	delete(r.reqKeys, id)
	for _, k := range keys {
		inf := r.inflight[k]
		if inf == nil {
			continue
		}
		inf.n--
		close(inf.changed)
		if inf.n <= 0 {
			delete(r.inflight, k)
		} else {
			inf.changed = make(chan struct{})
		}
	}
}
