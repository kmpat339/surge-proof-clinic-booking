package server

import (
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

var sample = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})? ([-+0-9.eEInfNa]+)$`)

// scrape fetches /metrics, checks every line is valid text format, and
// returns series -> value.
func scrape(t *testing.T, url string) map[string]float64 {
	t.Helper()
	resp, err := http.Get(url + wire.PathMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type %q", ct)
	}
	b, _ := io.ReadAll(resp.Body)
	out := map[string]float64{}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		m := sample.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("invalid metrics line %q", line)
		}
		v, err := strconv.ParseFloat(m[3], 64)
		if err != nil && m[3] != "+Inf" {
			t.Fatalf("bad value in %q", line)
		}
		out[m[1]+m[2]] = v
	}
	return out
}

func TestMetricsEndpoint(t *testing.T) {
	nodes := startCluster(t)
	l, followers := leaderOf(t, nodes)
	call(t, "POST", l.url+wire.PathSeed, wire.SeedRequest{Slots: []wire.Slot{{ClinicID: "c1", SlotID: "s", Type: "covid"}}}, nil)
	call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "c1", SlotID: "s", PatientID: "alice", IdempotencyKey: "a"}, nil) // log path
	call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "c1", SlotID: "s", PatientID: "bob", IdempotencyKey: "b"}, nil)   // fast path: taken
	call(t, "POST", l.url+wire.PathHold, wire.HoldRequest{ClinicID: "c1", SlotID: "s", PatientID: "alice", IdempotencyKey: "a"}, nil) // fast path: replay
	call(t, "GET", l.url+wire.PathSlots+"?clinic=c1&type=covid", nil, nil)
	time.Sleep(100 * time.Millisecond) // let followers catch up so lag is 0

	m := scrape(t, l.url)
	want := map[string]float64{
		`raft_is_leader`:   1,
		`raft_lease_valid`: 1,
		`http_requests_total{method="POST",endpoint="POST /v1/hold",status="201"}`: 2,
		`http_requests_total{method="POST",endpoint="POST /v1/hold",status="409"}`: 1,
		`raft_store_request_seconds_count{op="hold",path="log"}`:                   1,
		`raft_store_request_seconds_count{op="hold",path="fast"}`:                  2,
		`raft_store_operations_total{op="hold",outcome="duplicate"}`:               1,
		`raft_store_operations_total{op="hold",outcome="slot_taken"}`:              1,
		`raft_store_fast_path_total{kind="reject"}`:                                1,
		`raft_store_fast_path_total{kind="replay"}`:                                1,
		`raft_store_reads_total{kind="lease"}`:                                     1,
		`raft_follower_lag_entries{peer="` + followers[0].id + `"}`:                0,
	}
	for k, v := range want {
		got, ok := m[k]
		if !ok || got != v {
			t.Errorf("%s = %v (present %v), want %v", k, got, ok, v)
		}
	}
	for _, k := range []string{"raft_commit_seconds_count", "raft_fsync_seconds_count", "raft_store_consensus_seconds_count", "raft_store_batch_commands_count"} {
		if m[k] < 1 {
			t.Errorf("%s = %v, want > 0", k, m[k])
		}
	}
	// Followers report the same cluster view and fsync too, but are not leader.
	fm := scrape(t, followers[0].url)
	if fm["raft_is_leader"] != 0 || fm["raft_term"] != m["raft_term"] || fm["raft_fsync_seconds_count"] < 1 {
		t.Errorf("follower metrics: leader=%v term=%v fsyncs=%v", fm["raft_is_leader"], fm["raft_term"], fm["raft_fsync_seconds_count"])
	}
	if _, ok := m[`http_requests_total{method="GET",endpoint="GET /metrics",status="200"}`]; ok {
		t.Error("scrapes should not be counted as requests")
	}
}
