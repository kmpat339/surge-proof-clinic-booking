package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/core"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/replica"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// node is one in-process server: real TCP between Raft nodes, real HTTP API.
type node struct {
	id   string
	url  string
	rep  *replica.Replica
	http *httptest.Server
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func startCluster(t *testing.T) []*node {
	t.Helper()
	ids := []string{"n1", "n2", "n3"}
	raftAddrs, apiAddrs := map[string]string{}, map[string]string{}
	https := map[string]*httptest.Server{}
	for _, id := range ids {
		raftAddrs[id] = freePort(t)
		hs := httptest.NewUnstartedServer(nil)
		https[id] = hs
		apiAddrs[id] = hs.Listener.Addr().String()
	}
	dir := t.TempDir()
	var nodes []*node
	for _, id := range ids {
		tr, err := core.NewTCPTransport(id, raftAddrs[id], raftAddrs)
		if err != nil {
			t.Fatal(err)
		}
		ncfg := core.Config{ID: id, Peers: ids, DataDir: filepath.Join(dir, id),
			HeartbeatInterval: 20 * time.Millisecond, ElectionTimeout: 200 * time.Millisecond}
		cm := NewCoreMetrics()
		cm.Install(&ncfg)
		n, err := core.NewNode(ncfg, tr)
		if err != nil {
			t.Fatal(err)
		}
		rep := replica.New(n, booking.NewFSM(), replica.Config{})
		hs := https[id]
		srv := New(rep, apiAddrs)
		srv.Core = cm
		srv.Drops = tr.Dropped.Load
		hs.Config.Handler = srv.Handler()
		hs.Start()
		nodes = append(nodes, &node{id: id, url: hs.URL, rep: rep, http: hs})
		t.Cleanup(func() {
			hs.Close()
			n.Stop()
			rep.Stop()
			tr.Close()
		})
	}
	return nodes
}

func call(t *testing.T, method, url string, body any, out any) int {
	t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, url, rd)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func leaderOf(t *testing.T, nodes []*node) (*node, []*node) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			var st wire.Status
			if call(t, "GET", n.url+wire.PathStatus, nil, &st) == 200 && st.Role == "leader" && st.LeaseValid {
				var others []*node
				for _, o := range nodes {
					if o != n {
						others = append(others, o)
					}
				}
				return n, others
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil, nil
}

func TestHTTPBookingFlow(t *testing.T) {
	nodes := startCluster(t)
	l, followers := leaderOf(t, nodes)
	day := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

	seed := wire.SeedRequest{
		Slots: []wire.Slot{
			{ClinicID: "clinic-1", SlotID: "09:00", Type: "covid-vaccine", Start: day},
			{ClinicID: "clinic-1", SlotID: "09:15", Type: "covid-vaccine", Start: day.Add(15 * time.Minute)},
		},
		Pools: []wire.Pool{{ClinicID: "clinic-1", PoolID: "flu-pool", Type: "flu-shot", Start: day, Total: 1}},
	}
	if code := call(t, "POST", l.url+wire.PathSeed, seed, nil); code != 200 {
		t.Fatalf("seed: %d", code)
	}
	var open []wire.Slot
	if code := call(t, "GET", l.url+wire.PathSlots+"?clinic=clinic-1&type=covid-vaccine", nil, &open); code != 200 || len(open) != 2 {
		t.Fatalf("slots: %d %v", code, open)
	}

	var rc wire.Receipt
	if code := call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "09:00",
		PatientID: "alice", IdempotencyKey: "a1"}, &rc); code != 201 || rc.ExpiresAt.IsZero() {
		t.Fatalf("hold: %d %+v", code, rc)
	}
	// Same key again (a client retry): same receipt.
	var again wire.Receipt
	call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "09:00",
		PatientID: "alice", IdempotencyKey: "a1"}, &again)
	if !again.ExpiresAt.Equal(rc.ExpiresAt) {
		t.Fatalf("retry changed the receipt: %v vs %v", again.ExpiresAt, rc.ExpiresAt)
	}

	errCases := []struct {
		name string
		req  wire.HoldRequest
		code int
		want string
	}{
		{"taken", wire.HoldRequest{ClinicID: "clinic-1", SlotID: "09:00", PatientID: "bob", IdempotencyKey: "b1"}, 409, wire.CodeSlotTaken},
		{"has hold", wire.HoldRequest{ClinicID: "clinic-1", SlotID: "09:15", PatientID: "alice", IdempotencyKey: "a2"}, 409, wire.CodePatientHasHold},
		{"unknown", wire.HoldRequest{ClinicID: "clinic-1", SlotID: "23:59", PatientID: "carol", IdempotencyKey: "c1"}, 404, wire.CodeNotFound},
		{"no key", wire.HoldRequest{ClinicID: "clinic-1", SlotID: "09:15", PatientID: "dave"}, 400, wire.CodeBadRequest},
	}
	for _, c := range errCases {
		var eb wire.ErrorBody
		if code := call(t, "POST", l.url+wire.PathHold, c.req, &eb); code != c.code || eb.Error != c.want {
			t.Fatalf("%s: got %d %+v, want %d %s", c.name, code, eb, c.code, c.want)
		}
	}

	// A follower redirects to the leader's API address.
	var eb wire.ErrorBody
	if code := call(t, "POST", followers[0].url+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1",
		SlotID: "09:15", PatientID: "erin", IdempotencyKey: "e1"}, &eb); code != 421 || eb.Error != wire.CodeNotLeader ||
		"http://"+eb.LeaderAddr != l.url {
		t.Fatalf("follower: %d %+v (leader is %s)", code, eb, l.url)
	}

	// Confirm (twice: retry-safe), then release is refused (already booked).
	for i := 0; i < 2; i++ {
		var ok wire.OK
		if code := call(t, "POST", l.url+wire.PathConfirm, rc, &ok); code != 200 || ok.Status != "booked" {
			t.Fatalf("confirm %d: %d %+v", i, code, ok)
		}
	}
	if code := call(t, "POST", l.url+wire.PathRelease, rc, &eb); code != 410 || eb.Error != wire.CodeHoldExpired {
		t.Fatalf("release after booking: %d %+v", code, eb)
	}
	// Dose pool through the same endpoints.
	if code := call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "flu-pool",
		PatientID: "bob", IdempotencyKey: "b9"}, nil); code != 201 {
		t.Fatalf("dose hold: %d", code)
	}
	if code := call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "flu-pool",
		PatientID: "frank", IdempotencyKey: "f1"}, &eb); code != 409 || eb.Error != wire.CodeSlotTaken {
		t.Fatalf("sold-out pool: %d %+v", code, eb)
	}
	if code := call(t, "POST", l.url+"/v1/hold", "not json", &eb); code != 400 {
		t.Fatalf("bad JSON: %d", code)
	}
	if code := call(t, "GET", followers[1].url+wire.PathHealth, nil, nil); code != 200 {
		t.Fatalf("health: %d", code)
	}

	// Every node's exported state converges to the same thing.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var dumps []booking.Dump
		for _, n := range nodes {
			var d booking.Dump
			call(t, "GET", n.url+wire.PathExport, nil, &d)
			dumps = append(dumps, d)
		}
		if reflect.DeepEqual(dumps[0], dumps[1]) && reflect.DeepEqual(dumps[0], dumps[2]) {
			if dumps[0].Slots[0].Status != "booked" || dumps[0].Pools[0].HeldDoses != 1 {
				t.Fatalf("final state: %+v", dumps[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("exports did not converge:\n%s", fmt.Sprint(dumps))
		}
		time.Sleep(20 * time.Millisecond)
	}
}
