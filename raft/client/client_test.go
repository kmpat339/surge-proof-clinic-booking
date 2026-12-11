package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/internal/localcluster"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"
)

func newClient(t *testing.T, nodes []string) *Client {
	t.Helper()
	c, err := New(Config{Nodes: nodes, AttemptTimeout: 500 * time.Millisecond, MaxRetryTime: 15 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// followersFirst orders node addresses so the client starts at a follower and
// has to follow a redirect.
func followersFirst(lc *localcluster.Cluster, leader string) []string {
	var out []string
	for _, id := range lc.IDs {
		if id != leader {
			out = append(out, lc.Addr[id])
		}
	}
	return append(out, lc.Addr[leader])
}

func TestClientIsASlotStore(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	leader := lc.Leader(3 * time.Second)
	cl := newClient(t, followersFirst(lc, leader))
	var st slotstore.Store = cl
	ctx := context.Background()

	if err := cl.Seed(ctx, wire.SeedRequest{Slots: []wire.Slot{
		{ClinicID: "clinic-1", SlotID: "09:00", Type: "covid-vaccine"},
		{ClinicID: "clinic-1", SlotID: "09:15", Type: "covid-vaccine"},
	}}); err != nil {
		t.Fatal(err)
	}
	if cl.Stats().Redirects == 0 || cl.Leader() != "http://"+lc.Addr[leader] {
		t.Fatalf("client did not follow the redirect to the leader: %+v leader=%q", cl.Stats(), cl.Leader())
	}
	open, err := st.ListOpen(ctx, "clinic-1", "covid-vaccine")
	if err != nil || len(open) != 2 {
		t.Fatalf("ListOpen: %v %v", open, err)
	}
	h, err := st.Hold(ctx, "clinic-1", "09:00", "alice", "a1")
	if err != nil || h.ExpiresAt.IsZero() {
		t.Fatalf("hold: %+v %v", h, err)
	}
	checks := []struct {
		name string
		err  error
		want error
	}{
		{"taken", second(st.Hold(ctx, "clinic-1", "09:00", "bob", "b1")), slotstore.ErrSlotTaken},
		{"one hold", second(st.Hold(ctx, "clinic-1", "09:15", "alice", "a2")), slotstore.ErrPatientHasHold},
		{"unknown", second(st.Hold(ctx, "clinic-1", "nope", "carol", "c1")), slotstore.ErrNotFound},
	}
	for _, c := range checks {
		if !errors.Is(c.err, c.want) {
			t.Fatalf("%s: got %v, want %v", c.name, c.err, c.want)
		}
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := st.Confirm(ctx, h); err != nil {
		t.Fatalf("confirm retry: %v", err)
	}
	if err := st.Release(ctx, h); !errors.Is(err, slotstore.ErrHoldExpired) {
		t.Fatalf("release after booking: %v", err)
	}
	lc.Converge(3 * time.Second)
}

func second[T any](_ T, err error) error { return err }

// The server commits a hold but the connection drops before the reply. The
// client cannot know whether it worked, so it retries with the same key, and
// must get the SAME receipt back (not a second hold, not "slot taken").
func TestClientLostReplyGetsSameReceipt(t *testing.T) {
	var dropped atomic.Bool
	lc := localcluster.Start(t, localcluster.Options{Wrap: func(id string, h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == wire.PathHold && dropped.CompareAndSwap(false, true) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				if rec.Code != http.StatusCreated { // only drop the reply of a hold that worked
					dropped.Store(false)
					for k, v := range rec.Header() {
						w.Header()[k] = v
					}
					w.WriteHeader(rec.Code)
					w.Write(rec.Body.Bytes())
					return
				}
				conn, _, _ := w.(http.Hijacker).Hijack()
				conn.Close() // the hold committed; the patient never hears about it
				return
			}
			h.ServeHTTP(w, r)
		})
	}})
	leader := lc.Leader(3 * time.Second)
	cl := newClient(t, lc.Addrs())
	cl.cfg.Protocol = ProtocolHTTP // this test drops an HTTP reply (binary_test.go has the binary version)
	ctx := context.Background()
	if err := cl.Seed(ctx, wire.SeedRequest{Slots: []wire.Slot{{ClinicID: "c1", SlotID: "s", Type: "covid"}}}); err != nil {
		t.Fatal(err)
	}
	h, err := cl.Hold(ctx, "c1", "s", "alice", "k")
	if err != nil {
		t.Fatalf("hold after lost reply: %v", err)
	}
	if h.Replayed {
		t.Fatal("a retry of this call's own attempt was reported as a replay")
	}
	if !dropped.Load() {
		t.Fatal("test did not drop a reply")
	}
	d := lc.Converge(3 * time.Second)
	if d.Slots[0].Status != "held" || !d.Slots[0].HoldUntil.Equal(h.ExpiresAt) {
		t.Fatalf("receipt %v does not match stored hold %+v", h.ExpiresAt, d.Slots[0])
	}
	if d.Stats.HoldsGranted != 1 {
		t.Fatalf("%d holds granted, want 1", d.Stats.HoldsGranted)
	}
	if rs := lc.Replica(leader).Stats(); rs.FastReplays+d.Stats.Replays == 0 || cl.Stats().Retries == 0 {
		t.Fatalf("retry was not answered from the idempotency record: replica %+v client %+v", rs, cl.Stats())
	}
}

// A vaccine rush through the client while the leader is killed: every patient
// gets a definite answer (a dose, or sold out), none is told "unavailable",
// and exactly as many doses are held as patients were told "you got one".
func TestClientRidesThroughLeaderKill(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	leader := lc.Leader(3 * time.Second)
	cl := newClient(t, lc.Addrs())
	ctx := context.Background()
	if err := cl.Seed(ctx, wire.SeedRequest{Pools: []wire.Pool{{ClinicID: "c1", PoolID: "pool", Type: "covid", Total: 100}}}); err != nil {
		t.Fatal(err)
	}
	const patients = 300
	var got, soldOut atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < patients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i%60) * time.Millisecond)
			_, err := cl.Hold(ctx, "c1", "pool", fmt.Sprintf("p%d", i), "k")
			switch {
			case err == nil:
				got.Add(1)
			case errors.Is(err, slotstore.ErrSlotTaken):
				soldOut.Add(1)
			default:
				t.Errorf("patient %d: %v", i, err)
			}
		}(i)
	}
	time.Sleep(25 * time.Millisecond)
	lc.Kill(leader)
	wg.Wait()
	lc.Restart(leader)
	d := lc.Converge(5 * time.Second)
	if got.Load() != 100 || got.Load()+soldOut.Load() != patients || d.Pools[0].HeldDoses != 100 {
		t.Fatalf("got=%d soldOut=%d pool=%+v", got.Load(), soldOut.Load(), d.Pools[0])
	}
	t.Logf("leader killed mid-rush: 100/100 doses, client stats %+v", cl.Stats())
}

// With two of three nodes down there is no majority: calls must fail with
// ErrUnavailable at the deadline, not hang and not invent an answer.
func TestClientNoMajorityFailsAtDeadline(t *testing.T) {
	lc := localcluster.Start(t, localcluster.Options{})
	leader := lc.Leader(3 * time.Second)
	cl := newClient(t, lc.Addrs())
	if err := cl.Seed(context.Background(), wire.SeedRequest{Slots: []wire.Slot{{ClinicID: "c1", SlotID: "s", Type: "covid"}}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range lc.IDs {
		if id != leader {
			lc.Kill(id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err := cl.Hold(ctx, "c1", "s", "alice", "k")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if took := time.Since(start); took > 1500*time.Millisecond {
		t.Fatalf("took %v, should stop at the 1s deadline", took)
	}
}

func TestParseNodes(t *testing.T) {
	got := ParseNodes("n1=10.0.0.1:7000, 10.0.0.2:7000,,http://h3:7000")
	want := []string{"10.0.0.1:7000", "10.0.0.2:7000", "http://h3:7000"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}
