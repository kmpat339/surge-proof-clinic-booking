package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kmpat339/surge-proof-clinic-booking/raft/booking"
	"github.com/kmpat339/surge-proof-clinic-booking/raft/wire"
)

// proc is one raftnode process.
type proc struct {
	id, api string
	args    []string
	cmd     *exec.Cmd
	log     *os.File
}

// TestThreeProcessesSurviveLeaderKill is experiment R1 in miniature, with real
// processes, real TCP and real fsync: kill -9 the leader, check writes keep
// working and nothing acknowledged is lost, then restart the dead node from its
// WAL and check it catches up to exactly the same state.
func TestThreeProcessesSurviveLeaderKill(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs real processes; skipped in -short mode")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "raftnode")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	ids := []string{"n1", "n2", "n3"}
	raftAddrs, apiAddrs := map[string]string{}, map[string]string{}
	for _, id := range ids {
		raftAddrs[id], apiAddrs[id] = freePort(t), freePort(t)
	}
	join := func(m map[string]string) string {
		var parts []string
		for _, id := range ids {
			parts = append(parts, id+"="+m[id])
		}
		return strings.Join(parts, ",")
	}
	procs := map[string]*proc{}
	for _, id := range ids {
		procs[id] = &proc{id: id, api: "http://" + apiAddrs[id], args: []string{
			"-id", id, "-data", filepath.Join(dir, "data-"+id),
			"-raft-listen", raftAddrs[id], "-api-listen", apiAddrs[id],
			"-raft-peers", join(raftAddrs), "-api-peers", join(apiAddrs),
			"-heartbeat", "30ms", "-election-timeout", "300ms", "-fsync=true",
		}}
	}
	start := func(p *proc) {
		t.Helper()
		f, err := os.OpenFile(filepath.Join(dir, p.id+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		p.log = f
		p.cmd = exec.Command(bin, p.args...)
		p.cmd.Stdout, p.cmd.Stderr = f, f
		if err := p.cmd.Start(); err != nil {
			t.Fatal(err)
		}
	}
	kill := func(p *proc) {
		if p.cmd != nil && p.cmd.Process != nil {
			p.cmd.Process.Kill() // SIGKILL / TerminateProcess: no clean shutdown
			p.cmd.Wait()
			p.log.Close()
			p.cmd = nil
		}
	}
	for _, p := range procs {
		start(p)
	}
	t.Cleanup(func() {
		for _, p := range procs {
			kill(p)
		}
		if t.Failed() {
			for _, id := range ids {
				b, _ := os.ReadFile(filepath.Join(dir, id+".log"))
				t.Logf("--- %s log ---\n%s", id, tail(string(b), 30))
			}
		}
	})

	leader := waitLeader(t, procs, "")
	var slots []wire.Slot
	for i := 0; i < 10; i++ {
		slots = append(slots, wire.Slot{ClinicID: "clinic-1", SlotID: fmt.Sprintf("s%02d", i), Type: "covid-vaccine"})
	}
	mustCode(t, 200, post(t, leader.api+wire.PathSeed, wire.SeedRequest{Slots: slots}, nil))
	mustCode(t, 201, post(t, leader.api+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "s00",
		PatientID: "alice", IdempotencyKey: "a"}, nil))

	killedAt := time.Now()
	kill(leader)
	newLeader := waitLeader(t, procs, leader.id)
	t.Logf("leader %s killed; %s leading after %v", leader.id, newLeader.id, time.Since(killedAt).Round(time.Millisecond))

	// Alice's acknowledged hold survived the crash.
	var eb wire.ErrorBody
	mustCode(t, 409, post(t, newLeader.api+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "s00",
		PatientID: "bob", IdempotencyKey: "b"}, &eb))
	if eb.Error != wire.CodeSlotTaken {
		t.Fatalf("bob on s00: %+v", eb)
	}
	mustCode(t, 201, post(t, newLeader.api+wire.PathHold, wire.HoldRequest{ClinicID: "clinic-1", SlotID: "s01",
		PatientID: "carol", IdempotencyKey: "c"}, nil))

	// Restart the killed node: it replays its WAL and catches up.
	start(leader)
	deadline := time.Now().Add(10 * time.Second)
	for {
		var a, b booking.Dump
		ga := get(t, leader.api+wire.PathExport, &a)
		gb := get(t, newLeader.api+wire.PathExport, &b)
		if ga == 200 && gb == 200 && a.AppliedIndex > 0 && reflect.DeepEqual(a, b) {
			held := 0
			for _, s := range a.Slots {
				if s.Status == "held" {
					held++
				}
			}
			if held != 2 {
				t.Fatalf("want 2 held slots after recovery, got %d: %+v", held, a.Slots)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node did not catch up (applied %d vs %d)", a.AppliedIndex, b.AppliedIndex)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitLeader(t *testing.T, procs map[string]*proc, exclude string) *proc {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for id, p := range procs {
			if id == exclude || p.cmd == nil {
				continue
			}
			var st wire.Status
			if get(t, p.api+wire.PathStatus, &st) == 200 && st.Role == "leader" && st.LeaseValid {
				return p
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil
}

var client = &http.Client{Timeout: 2 * time.Second}

func post(t *testing.T, url string, body, out any) int {
	b, _ := json.Marshal(body)
	resp, err := client.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if out != nil {
		json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func get(t *testing.T, url string, out any) int {
	resp, err := client.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if out != nil {
		json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func mustCode(t *testing.T, want, got int) {
	t.Helper()
	if got != want {
		t.Fatalf("HTTP status %d, want %d", got, want)
	}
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

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
