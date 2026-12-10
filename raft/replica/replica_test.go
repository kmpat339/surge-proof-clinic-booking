package replica

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

// cluster runs 3 replicas (Raft node + state machine + batcher) on a simulated network.
type cluster struct {
	t   *testing.T
	net *core.SimNetwork
	ids []string
	dir string
	cfg Config
	// attempt is how long a client waits for one try before retrying.
	attempt time.Duration
	mu      sync.Mutex
	reps    map[string]*Replica
}

func newCluster(t *testing.T, cfg Config) *cluster {
	t.Helper()
	c := &cluster{t: t, net: core.NewSimNetwork(1), ids: []string{"n1", "n2", "n3"},
		dir: t.TempDir(), cfg: cfg, attempt: 500 * time.Millisecond, reps: map[string]*Replica{}}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id string) {
	c.t.Helper()
	n, err := core.NewNode(core.Config{
		ID: id, Peers: c.ids, DataDir: filepath.Join(c.dir, id),
		HeartbeatInterval: 20 * time.Millisecond, ElectionTimeout: 200 * time.Millisecond,
	}, c.net.Transport(id))
	if err != nil {
		c.t.Fatal(err)
	}
	// A restarted node gets an empty state machine and rebuilds it by replaying the log.
	r := New(n, booking.NewFSM(), c.cfg)
	c.mu.Lock()
	c.reps[id] = r
	c.mu.Unlock()
}

func (c *cluster) stop(id string) {
	c.mu.Lock()
	r := c.reps[id]
	delete(c.reps, id)
	c.mu.Unlock()
	if r != nil {
		r.Node().Stop()
		r.Stop()
		if err := r.ApplyError(); err != nil {
			c.t.Errorf("%s: state machine error: %v", id, err)
		}
	}
}

func (c *cluster) leader(timeout time.Duration) *Replica {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for _, r := range c.reps {
			if r.Node().Status().Role == core.Leader {
				c.mu.Unlock()
				return r
			}
		}
		c.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return nil
}

// do is a client: it sends cmd to whoever leads and retries retryable errors
// (same idempotency key), as a real client would after a timeout.
func (c *cluster) do(cmd booking.Command, timeout time.Duration) (booking.Result, error) {
	deadline := time.Now().Add(timeout)
	for {
		var rep *Replica
		c.mu.Lock()
		for _, r := range c.reps {
			if r.Node().Status().Role == core.Leader {
				rep = r
			}
		}
		c.mu.Unlock()
		var res booking.Result
		err := &core.NotLeaderError{}
		var e error = err
		if rep != nil {
			ctx, cancel := context.WithTimeout(context.Background(), c.attempt)
			res, e = rep.Submit(ctx, cmd)
			cancel()
		}
		if e == nil || !IsRetryable(e) {
			return res, e
		}
		if time.Now().After(deadline) {
			return res, fmt.Errorf("gave up: %w", e)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// converge waits until every running replica has applied the same index, then
// checks that their state machines are identical and invariants hold.
func (c *cluster) converge(timeout time.Duration) booking.Dump {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		var dumps []booking.Dump
		var commit uint64
		for _, r := range c.reps {
			if s := r.Node().Status(); s.Role == core.Leader {
				commit = s.Commit
			}
		}
		same := commit > 0
		for _, r := range c.reps {
			if r.FSM().Applied() != commit {
				same = false
			}
			dumps = append(dumps, r.FSM().Export())
		}
		c.mu.Unlock()
		if same {
			for i := 1; i < len(dumps); i++ {
				// Stats count work done while applying, identical on every replica too.
				if !reflect.DeepEqual(dumps[0], dumps[i]) {
					c.t.Fatalf("replicas diverged:\n%+v\n%+v", dumps[0], dumps[i])
				}
			}
			c.mu.Lock()
			for id, r := range c.reps {
				if err := r.FSM().CheckInvariants(); err != nil {
					c.t.Fatalf("%s: %v", id, err)
				}
			}
			c.mu.Unlock()
			return dumps[0]
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("replicas did not converge (leader commit %d)", commit)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func seedSlot(clinic, id string) booking.Command {
	return booking.Command{Type: booking.CmdSeedSlot, Clinic: clinic, ID: id, ApptTyp: "covid"}
}

func holdCmd(clinic, id, patient, key string) booking.Command {
	return booking.Command{Type: booking.CmdHold, Clinic: clinic, ID: id, Patient: patient, IdemKey: key}
}

// ---------------------------------------------------------------- tests

func TestSubmitLeaderAndFollower(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	if _, err := l.Submit(context.Background(), seedSlot("c1", "s1")); err != nil {
		t.Fatal(err)
	}
	res, err := l.Submit(context.Background(), holdCmd("c1", "s1", "alice", "k1"))
	if err != nil || res.Code != booking.OK || res.Hold.PatientID != "alice" {
		t.Fatalf("hold: %+v %v", res, err)
	}
	for _, id := range c.ids {
		if r := c.reps[id]; r != l {
			_, err := r.Submit(context.Background(), holdCmd("c1", "s1", "bob", "k2"))
			var nl *core.NotLeaderError
			if !errors.As(err, &nl) || nl.Leader != l.Node().Status().ID {
				t.Fatalf("follower: want NotLeaderError naming %s, got %v", l.Node().Status().ID, err)
			}
		}
	}
	c.converge(3 * time.Second)
}

// 1,000 patients click the same slot at once. Exactly one wins, and batching
// packs the requests into far fewer log entries than requests.
func TestThousandPatientsOneSlot(t *testing.T) {
	c := newCluster(t, Config{})
	l := c.leader(3 * time.Second)
	if _, err := l.Submit(context.Background(), seedSlot("c1", "10:30")); err != nil {
		t.Fatal(err)
	}
	before := l.Node().Status().LastIndex
	const patients = 1000
	var wins, taken atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < patients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := l.Submit(context.Background(), holdCmd("c1", "10:30", fmt.Sprintf("p%d", i), "k"))
			switch {
			case err != nil:
				t.Error(err)
			case res.Code == booking.OK:
				wins.Add(1)
			case res.Code == booking.CodeSlotTaken:
				taken.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 || taken.Load() != patients-1 {
		t.Fatalf("wins=%d taken=%d", wins.Load(), taken.Load())
	}
	entries := l.Node().Status().LastIndex - before
	t.Logf("%d requests -> %d log entries (avg %.0f per entry)", patients, entries, float64(patients)/float64(entries))
	if entries >= patients/2 {
		t.Fatalf("batching is not working: %d entries for %d requests", entries, patients)
	}
	d := c.converge(3 * time.Second)
	if d.Slots[0].Status != string(slotstore.StatusHeld) {
		t.Fatalf("slot state: %+v", d.Slots[0])
	}
}

// A vaccine opens: 600 patients rush a pool of 200 doses, and the leader is
// killed in the middle. Clients retry with the same idempotency key. Nobody
// may get a dose twice, the pool may not be oversold, and every patient told
// "you got a dose" must really hold one at the end.
func TestDoseRushSurvivesLeaderCrash(t *testing.T) {
	c := newCluster(t, Config{})
	c.leader(3 * time.Second)
	// Slow network + impatient clients: many commits finish AFTER the client
	// gave up, so its retry must be answered from the idempotency record.
	c.net.SetDelay(30*time.Millisecond, 70*time.Millisecond)
	c.attempt = 100 * time.Millisecond
	if _, err := c.do(booking.Command{Type: booking.CmdSeedPool, Clinic: "c1", ID: "pool", ApptTyp: "covid", Total: 200}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	const patients = 600
	got := make([]booking.Result, patients)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < patients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			time.Sleep(time.Duration(i%50) * time.Millisecond) // spread arrivals over the crash
			res, err := c.do(holdCmd("c1", "pool", fmt.Sprintf("p%d", i), "k"), 20*time.Second)
			if err != nil {
				t.Errorf("patient %d: %v", i, err)
			}
			got[i] = res
		}(i)
	}
	close(start)
	time.Sleep(150 * time.Millisecond)
	old := c.leader(time.Second).Node().Status().ID
	c.stop(old) // kill the leader mid-rush
	wg.Wait()
	c.start(old) // it comes back and replays its log
	c.net.SetDelay(0, 0)
	d := c.converge(5 * time.Second)

	told := 0
	for _, r := range got {
		if r.Code == booking.OK {
			told++
		}
	}
	p := d.Pools[0]
	if told != int(p.HeldDoses) || p.Remaining+p.HeldDoses != p.Total {
		t.Fatalf("patients told OK=%d, pool=%+v", told, p)
	}
	if told != 200 {
		t.Fatalf("600 patients for 200 doses should sell out, sold %d", told)
	}
	if d.Stats.Replays == 0 {
		t.Fatal("no retry hit an idempotency record; the test did not exercise unknown outcomes")
	}
	t.Logf("leader %s killed mid-rush; %d doses held, %d replays answered from idempotency records",
		old, told, d.Stats.Replays)
}

// A leader whose clock is behind (or jumps back) must never move the state
// machine's time backwards: holds would then expire later on some nodes.
func TestTimestampsNeverGoBackwards(t *testing.T) {
	var fake atomic.Int64
	fake.Store(time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC).UnixNano())
	c := newCluster(t, Config{Clock: func() time.Time { return time.Unix(0, fake.Load()) }})
	l := c.leader(3 * time.Second)
	if _, err := l.Submit(context.Background(), seedSlot("c1", "s")); err != nil {
		t.Fatal(err)
	}
	t1 := l.FSM().Now()
	fake.Add(int64(-time.Hour)) // clock jumps back an hour
	res, err := l.Submit(context.Background(), holdCmd("c1", "s", "alice", "k"))
	if err != nil || res.Code != booking.OK {
		t.Fatalf("hold: %+v %v", res, err)
	}
	if l.FSM().Now().Before(t1) {
		t.Fatalf("state machine time went backwards: %v -> %v", t1, l.FSM().Now())
	}
	if !res.Hold.ExpiresAt.Equal(t1.Add(slotstore.HoldDuration)) {
		t.Fatalf("hold expiry %v used the backwards clock (want %v)", res.Hold.ExpiresAt, t1.Add(slotstore.HoldDuration))
	}
}
