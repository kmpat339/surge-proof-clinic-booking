// Package linearize checks a booking history for linearizability with
// Porcupine (Athalye; the same approach as Jepsen's Knossos): is there one
// order of all operations, consistent with when each started and finished
// (real time), in which every answer clients got is what a single, correct,
// one-at-a-time booking store would have given?
//
// If yes, the store behaved as if it were one machine processing requests one
// by one, even though it is three machines, a network, crashes and retries.
//
// The model is split per slot or dose pool (Porcupine checks each key on its
// own; that is sound because a key's history does not depend on other keys).
// A ListOpen result becomes one "was this key open?" read per key it covers.
//
// Unknown outcomes (the client never got an answer) may have taken effect at
// any time after they started, or never; the model explores both.
//
// Two deliberate leniencies, which can only hide bugs, never report false
// ones: patient_has_hold is accepted whenever the key could be held (that
// rule depends on OTHER keys), and a Release reported OK is accepted even if
// the hold was already gone (the client reports success when an earlier
// attempt with an unknown outcome did the release).
package linearize

import (
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/history"
)

// IsPool reports whether a key (slot ID) names a dose pool. The load
// generator and chaos test name pools with "pool" in the ID.
func IsPool(slotID string) bool { return strings.Contains(slotID, "pool") }

type input struct {
	Key     string // clinic/slot
	Op      string // hold, confirm, release, read
	Patient string
	IdemKey string
	Expires int64 // receipt expiry sent with confirm/release (0 = none)
	// Retried: this (patient, idempotency key) appears more than once in the
	// history. Only those need an idempotency record in the model state;
	// keeping records for every request would make states grow with the
	// history and Porcupine's memory grow with its square.
	Retried bool
}

type output struct {
	Outcome string
	Expires int64 // hold ok: receipt expiry
	Open    bool  // read: listed as open
}

// state of one key. All fields are comparable, so states compare with ==.
// Maps are encoded as sorted strings to keep that property.
type state struct {
	Exists    bool // seeded (seeds are not in the history; may happen any time)
	Pool      bool
	Status    byte   // slot: 0 open, 1 held, 2 booked
	Holder    string // slot
	Exp       int64  // slot: hold/booking expiry; 0 = unknown (from an unknown-outcome hold)
	Remaining int    // pool
	Holds     string // pool: sorted "patient|exp|booked;" entries
	Idem      string // sorted "patient\x00key|outcome|exp;" first answers per idempotency key
}

const (
	open byte = iota
	held
	booked
)

// ---------------------------------------------------------------- encoded maps

type entry struct {
	k, v1 string
	v2    int64
	b     bool
}

func decode(s string) []entry {
	if s == "" {
		return nil
	}
	var out []entry
	for _, part := range strings.Split(strings.TrimSuffix(s, ";"), ";") {
		f := strings.SplitN(part, "|", 4)
		e := entry{k: f[0]}
		if len(f) > 1 {
			e.v1 = f[1]
		}
		if len(f) > 2 {
			e.v2, _ = strconv.ParseInt(f[2], 10, 64)
		}
		if len(f) > 3 {
			e.b = f[3] == "1"
		}
		out = append(out, e)
	}
	return out
}

func encode(es []entry) string {
	sort.Slice(es, func(i, j int) bool { return es[i].k < es[j].k })
	var b strings.Builder
	for _, e := range es {
		b.WriteString(e.k)
		b.WriteByte('|')
		b.WriteString(e.v1)
		b.WriteByte('|')
		b.WriteString(strconv.FormatInt(e.v2, 10))
		b.WriteByte('|')
		if e.b {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
		b.WriteByte(';')
	}
	return b.String()
}

func get(s, k string) (entry, bool) {
	for _, e := range decode(s) {
		if e.k == k {
			return e, true
		}
	}
	return entry{}, false
}

func put(s string, e entry) string {
	es := decode(s)
	for i := range es {
		if es[i].k == e.k {
			es[i] = e
			return encode(es)
		}
	}
	return encode(append(es, e))
}

func del(s, k string) string {
	es := decode(s)
	out := es[:0]
	for _, e := range es {
		if e.k != k {
			out = append(out, e)
		}
	}
	return encode(out)
}

// expMatch: a receipt naming expiry r matches a hold with expiry h. Zero on
// either side means "not known", which matches anything.
func expMatch(r, h int64) bool { return r == 0 || h == 0 || r == h }

// ---------------------------------------------------------------- model

// step returns every state the key could be in after this op, given the
// answer the client saw. Empty = impossible (not linearizable here).
func step(s state, in input, out output) []state {
	var next []state
	// A seed is invisible in the history and can happen at any moment; an op
	// may run against the key before or after it exists.
	starts := []state{s}
	if !s.Exists {
		seeded := s
		seeded.Exists = true
		starts = append(starts, seeded)
	}
	for _, st := range starts {
		next = append(next, stepExisting(st, in, out)...)
	}
	return next
}

func stepExisting(s state, in input, out output) []state {
	if out.Outcome == history.Unknown || out.Outcome == history.Error {
		// The op may not have happened at all, or happened with any answer.
		res := []state{s}
		for _, o := range possibleOutcomes(in) {
			res = append(res, apply(s, in, output{Outcome: o})...)
		}
		return res
	}
	return apply(s, in, out)
}

func possibleOutcomes(in input) []string {
	switch in.Op {
	case history.OpHold:
		// Granted, or rejected AND recorded for its idempotency key (the log
		// path records rejections, so a later retry may replay one).
		return []string{history.OK, history.SlotTaken, history.PatientHasHold, history.NotFound}
	case history.OpConfirm, history.OpRelease:
		return []string{history.OK}
	}
	return nil
}

// apply is the sequential specification: the answer a correct store gives.
func apply(s state, in input, out output) []state {
	switch in.Op {
	case "read":
		listed := s.Exists && ((!s.Pool && s.Status == open) || (s.Pool && s.Remaining > 0))
		if out.Open == listed {
			return []state{s}
		}
		return nil
	case history.OpHold:
		return hold(s, in, out)
	case history.OpConfirm:
		return confirm(s, in, out)
	case history.OpRelease:
		return release(s, in, out)
	}
	return nil
}

func hold(s state, in input, out output) []state {
	idemK := in.Patient + "\x00" + in.IdemKey
	rec, seen := entry{}, false
	if in.Retried {
		rec, seen = get(s.Idem, idemK)
	}
	var res []state

	// Replay: a retry gets the first answer back, unchanged.
	if seen && rec.v1 == out.Outcome {
		if out.Outcome != history.OK {
			res = append(res, s)
		} else if expMatch(out.Expires, rec.v2) {
			r := s
			if rec.v2 == 0 && out.Expires != 0 { // learn the expiry an unknown hold got
				r.Idem = put(r.Idem, entry{k: idemK, v1: history.OK, v2: out.Expires})
				if !r.Pool && r.Holder == in.Patient && r.Exp == 0 {
					r.Exp = out.Expires
				}
				if r.Pool {
					if h, ok := get(r.Holds, in.Patient); ok && h.v2 == 0 {
						h.v2 = out.Expires
						r.Holds = put(r.Holds, h)
					}
				}
			}
			res = append(res, r)
		}
	}
	// Fresh evaluation: allowed unless this key already GOT a hold (then only
	// the replay above is legal). Rejections are not always recorded (the
	// fast path answers without the log), so after a rejection a retry may be
	// evaluated again.
	if seen && rec.v1 == history.OK {
		return res
	}
	remember := func(r state) state {
		if in.Retried && !seen {
			r.Idem = put(r.Idem, entry{k: idemK, v1: out.Outcome, v2: out.Expires})
		}
		return r
	}
	if !s.Exists {
		if out.Outcome == history.NotFound {
			res = append(res, remember(s))
		}
		return res
	}
	if s.Pool {
		_, has := get(s.Holds, in.Patient)
		switch out.Outcome {
		case history.OK:
			if !has && s.Remaining > 0 {
				r := s
				r.Remaining--
				r.Holds = put(r.Holds, entry{k: in.Patient, v2: out.Expires})
				res = append(res, remember(r))
			}
		case history.PatientHasHold:
			res = append(res, remember(s)) // own dose here, or a hold elsewhere (other key)
		case history.SlotTaken:
			if !has && s.Remaining == 0 {
				res = append(res, remember(s))
			}
		}
		return res
	}
	switch out.Outcome {
	case history.OK:
		if s.Status == open {
			r := s
			r.Status, r.Holder, r.Exp = held, in.Patient, out.Expires
			res = append(res, remember(r))
		}
	case history.SlotTaken:
		if s.Status != open {
			res = append(res, remember(s))
		}
	case history.PatientHasHold:
		if s.Status == open { // the store checks "taken" before "patient has a hold"
			res = append(res, remember(s))
		}
	}
	return res
}

func confirm(s state, in input, out output) []state {
	if s.Pool {
		h, ok := get(s.Holds, in.Patient)
		can := s.Exists && ok && expMatch(in.Expires, h.v2)
		switch {
		case out.Outcome == history.OK && can:
			r := s
			h.b = true
			if h.v2 == 0 {
				h.v2 = in.Expires
			}
			r.Holds = put(r.Holds, h)
			return []state{r}
		case out.Outcome == history.HoldExpired && !can:
			return []state{s}
		}
		return nil
	}
	mine := s.Exists && s.Holder == in.Patient && s.Status != open && expMatch(in.Expires, s.Exp)
	switch {
	case out.Outcome == history.OK && mine:
		r := s
		r.Status = booked // held -> booked, or already booked (a retry): same result
		if r.Exp == 0 {
			r.Exp = in.Expires
		}
		return []state{r}
	case out.Outcome == history.HoldExpired && !mine:
		return []state{s}
	}
	return nil
}

func release(s state, in input, out output) []state {
	var res []state
	if s.Pool {
		h, ok := get(s.Holds, in.Patient)
		can := s.Exists && ok && !h.b && expMatch(in.Expires, h.v2)
		switch out.Outcome {
		case history.OK:
			if can {
				r := s
				r.Holds = del(r.Holds, in.Patient)
				r.Remaining++
				res = append(res, r)
			} else {
				res = append(res, s) // already released by an earlier attempt (client rule)
			}
		case history.HoldExpired:
			if !can {
				res = append(res, s)
			}
		}
		return res
	}
	can := s.Exists && s.Status == held && s.Holder == in.Patient && expMatch(in.Expires, s.Exp)
	switch out.Outcome {
	case history.OK:
		if can {
			r := s
			r.Status, r.Holder, r.Exp = open, "", 0
			res = append(res, r)
		} else {
			res = append(res, s)
		}
	case history.HoldExpired:
		if !can {
			res = append(res, s)
		}
	}
	return res
}

// Model returns the Porcupine model. poolTotals gives each pool's size
// (from the final state), keyed "clinic/pool".
func Model(poolTotals map[string]int) porcupine.Model {
	nm := porcupine.NondeterministicModel{
		Partition: partition,
		Init:      func() []interface{} { return []interface{}{nil} }, // decided on first op (needs the key)
		Step: func(st, in, out interface{}) []interface{} {
			i, o := in.(input), out.(output)
			var s state
			if st == nil {
				s = state{Pool: IsPool(strings.SplitN(i.Key, "/", 2)[1]), Remaining: poolTotals[i.Key]}
			} else {
				s = st.(state)
			}
			var res []interface{}
			for _, n := range step(s, i, o) {
				res = append(res, n)
			}
			return res
		},
		Equal: func(a, b interface{}) bool { return a == b },
		Hash: func(st interface{}) uint64 {
			if st == nil {
				return 0
			}
			s := st.(state)
			h := fnv.New64a()
			fmt.Fprintf(h, "%v|%v|%d|%s|%d|%d|%s|%s", s.Exists, s.Pool, s.Status, s.Holder, s.Exp, s.Remaining, s.Holds, s.Idem)
			return h.Sum64()
		},
		DescribeOperation: func(in, out interface{}) string {
			i, o := in.(input), out.(output)
			if i.Op == "read" {
				return fmt.Sprintf("read %s -> open=%v", i.Key, o.Open)
			}
			return fmt.Sprintf("%s %s by %s -> %s", i.Op, i.Key, i.Patient, o.Outcome)
		},
		DescribeState: func(st interface{}) string {
			if st == nil {
				return "(not seen)"
			}
			s := st.(state)
			if !s.Exists {
				return "not seeded"
			}
			if s.Pool {
				return fmt.Sprintf("pool: %d left, holds %s", s.Remaining, s.Holds)
			}
			return fmt.Sprintf("%s by %q", []string{"open", "held", "booked"}[s.Status], s.Holder)
		},
	}
	return nm.ToModel()
}

func partition(h []porcupine.Operation) [][]porcupine.Operation {
	by := map[string][]porcupine.Operation{}
	var keys []string
	for _, op := range h {
		k := op.Input.(input).Key
		if _, ok := by[k]; !ok {
			keys = append(keys, k)
		}
		by[k] = append(by[k], op)
	}
	sort.Strings(keys)
	out := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		out = append(out, by[k])
	}
	return out
}

// ---------------------------------------------------------------- history conversion

// Operations converts a client history into Porcupine operations.
//
//   - Ops with an unknown outcome get Return = "after everything": they may
//     have taken effect at any point after they started.
//   - A list op becomes one read per key of that clinic, from the key's first
//     operation until ReadTail after its last one. Reads before a key's first
//     operation can't be checked (the seed time is unknown). Reads after it
//     are exactly where a stale replica or an expired lease would show; the
//     tail bounds the cost on long runs.
func Operations(ops []history.Op) []porcupine.Operation {
	return OperationsWithTail(ops, ReadTail)
}

// ReadTail is how long after a key's last operation list results are still
// checked against it.
const ReadTail = 2 * time.Second

// OperationsWithTail is Operations with a custom read tail.
func OperationsWithTail(ops []history.Op, tail time.Duration) []porcupine.Operation {
	// A shed request had no effect and returned no data: it constrains
	// nothing, so leave it out.
	kept := ops[:0:0]
	for _, o := range ops {
		if o.Outcome != history.Busy {
			kept = append(kept, o)
		}
	}
	ops = kept
	var maxEnd int64
	type window struct{ start, end int64 }
	type pk struct{ clinic, slot, patient, key string }
	seenKey := map[pk]int{}
	for _, o := range ops {
		if o.Op == history.OpHold && o.Key != "" {
			seenKey[pk{o.Clinic, o.Slot, o.Patient, o.Key}]++
		}
	}
	active := map[string]*window{}      // key -> first start .. last end
	clinicKeys := map[string][]string{} // clinic -> keys
	for _, o := range ops {
		if o.End > maxEnd {
			maxEnd = o.End
		}
		if o.Op == history.OpList || o.Slot == "" {
			continue
		}
		k := o.Clinic + "/" + o.Slot
		w := active[k]
		if w == nil {
			w = &window{start: o.Start, end: o.End}
			active[k] = w
			clinicKeys[o.Clinic] = append(clinicKeys[o.Clinic], k)
		}
		w.start = min(w.start, o.Start)
		end := o.End
		if o.Outcome == history.Unknown || o.Outcome == history.Error {
			end = math.MaxInt64 / 2 // may take effect any time later
		}
		w.end = max(w.end, end)
	}
	never := maxEnd + int64(time.Hour)

	var out []porcupine.Operation
	for _, o := range ops {
		if o.Op == history.OpList {
			if o.Outcome != history.OK {
				continue // no answer, nothing observed
			}
			listed := map[string]bool{}
			for _, id := range o.Open {
				listed[o.Clinic+"/"+id] = true
			}
			for _, k := range clinicKeys[o.Clinic] {
				w := active[k]
				if o.End < w.start || o.Start > w.end+int64(tail) {
					continue
				}
				out = append(out, porcupine.Operation{ClientId: o.Client, Call: o.Start, Return: o.End,
					Input: input{Key: k, Op: "read"}, Output: output{Outcome: history.OK, Open: listed[k]}})
			}
			continue
		}
		ret := o.End
		if o.Outcome == history.Unknown || o.Outcome == history.Error {
			ret = never
		}
		out = append(out, porcupine.Operation{ClientId: o.Client, Call: o.Start, Return: ret,
			Input: input{Key: o.Clinic + "/" + o.Slot, Op: o.Op, Patient: o.Patient, IdemKey: o.Key, Expires: confirmExpiry(o),
				Retried: seenKey[pk{o.Clinic, o.Slot, o.Patient, o.Key}] > 1},
			Output: output{Outcome: o.Outcome, Expires: holdExpiry(o)}})
	}
	return out
}

func holdExpiry(o history.Op) int64 {
	if o.Op == history.OpHold && o.Outcome == history.OK {
		return o.ExpiresAt
	}
	return 0
}

func confirmExpiry(o history.Op) int64 {
	if o.Op == history.OpConfirm || o.Op == history.OpRelease {
		return o.ExpiresAt
	}
	return 0
}

// Result of a check.
type Result struct {
	Verdict    porcupine.CheckResult // Ok, Illegal, or Unknown (timed out)
	Operations int
	Keys       int
	Took       time.Duration
	info       porcupine.LinearizationInfo
	model      porcupine.Model
}

// Check runs Porcupine on a history. poolTotals maps "clinic/pool" to the
// pool's total doses.
func Check(ops []history.Op, poolTotals map[string]int, timeout time.Duration) Result {
	pops := Operations(ops)
	m := Model(poolTotals)
	start := time.Now()
	verdict, info := porcupine.CheckOperationsVerbose(m, pops, timeout)
	return Result{Verdict: verdict, Operations: len(pops), Keys: len(partition(pops)), Took: time.Since(start), info: info, model: m}
}

// Visualize writes Porcupine's interactive HTML view of the check (for a
// failure it shows the longest linearizable prefix and where it breaks).
func (r Result) Visualize(path string) error {
	return porcupine.VisualizePath(r.model, r.info, path)
}
