package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestParseCredsBlock(t *testing.T) {
	block := "[default]\naws_access_key_id=ASIAEXAMPLE\naws_secret_access_key=abc/def+ghi\naws_session_token=IQoJb3JpZ2luX2VjE...==\n"
	kv, err := parseCredsBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	if kv["aws_access_key_id"] != "ASIAEXAMPLE" || kv["aws_secret_access_key"] != "abc/def+ghi" || !strings.HasSuffix(kv["aws_session_token"], "==") {
		t.Fatalf("parsed %v", kv)
	}
	if _, err := parseCredsBlock("aws_access_key_id=ASIA\n"); err == nil || !strings.Contains(err.Error(), "aws_session_token") {
		t.Fatalf("incomplete block: err=%v, want it to name the missing keys", err)
	}
}

func TestUpsertDefaultKeepsOtherProfiles(t *testing.T) {
	kv := map[string]string{"aws_access_key_id": "NEW", "aws_secret_access_key": "S", "aws_session_token": "T"}
	old := "[work]\naws_access_key_id=WORK\n\n[default]\naws_access_key_id=OLD\naws_secret_access_key=OLDS\naws_session_token=OLDT\n\n[other]\nregion=x\n"
	got := upsertDefault(old, kv)
	for _, want := range []string{"[work]\naws_access_key_id=WORK", "[default]\naws_access_key_id=NEW\naws_secret_access_key=S\naws_session_token=T", "[other]\nregion=x"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "OLD") {
		t.Errorf("old default credentials kept:\n%s", got)
	}
	if got := upsertDefault("", kv); !strings.HasPrefix(got, "[default]\naws_access_key_id=NEW") {
		t.Errorf("empty file: got\n%s", got)
	}
}

func TestParsePlan(t *testing.T) {
	plan := `{"resource_changes":[
	  {"address":"module.network.aws_vpc.this","module_address":"module.network","change":{"actions":["create"]}},
	  {"address":"module.booking_service.aws_ecs_service.this","module_address":"module.booking_service","change":{"actions":["update"]}},
	  {"address":"module.booking_service.aws_ecs_task_definition.this","module_address":"module.booking_service","change":{"actions":["delete","create"]}},
	  {"address":"module.data.aws_dynamodb_table.this[\"slots\"]","module_address":"module.data","change":{"actions":["no-op"]}},
	  {"address":"data.aws_iam_role.lab_role","module_address":"","change":{"actions":["read"]}}
	]}`
	ps, err := parsePlan([]byte(plan))
	if err != nil {
		t.Fatal(err)
	}
	if ps.Create != 1 || ps.Update != 1 || ps.Replace != 1 || ps.Delete != 0 || ps.total() != 3 {
		t.Fatalf("got %+v", ps)
	}
	if m := moduleOf(ps.Changes[0]); m != "network" {
		t.Errorf("moduleOf = %q", m)
	}
}

func TestShortAddr(t *testing.T) {
	if got := shortAddr("module.cache.aws_elasticache_cluster.this"); got != "cache/aws_elasticache_cluster.this" {
		t.Errorf("got %q", got)
	}
}

func TestSettingsValues(t *testing.T) {
	cases := []struct {
		name, raw, back string
	}{
		{"health_check_interval", "10", "10"},
		{"autoscaling_enabled", "true", "true"},
		{"extra_env", "HOLD_MODE=naive, CACHE_TTL_MS=1000", "CACHE_TTL_MS=1000,HOLD_MODE=naive"},
		{"operator_cidrs", "1.2.3.4/32, 5.6.7.8/32", "1.2.3.4/32,5.6.7.8/32"},
		{"autoscaling_metric", "requests", "requests"},
	}
	for _, c := range cases {
		s, _ := findSetting(c.name)
		v, err := parseValue(s, c.raw)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := formatValue(v); got != c.back {
			t.Errorf("%s: %q -> %q, want %q", c.name, c.raw, got, c.back)
		}
	}
	for _, bad := range [][2]string{{"health_check_interval", "ten"}, {"autoscaling_metric", "memory"}, {"extra_env", "NOEQUALS"}, {"autoscaling_enabled", "maybe"}} {
		s, _ := findSetting(bad[0])
		if _, err := parseValue(s, bad[1]); err == nil {
			t.Errorf("%s accepted %q", bad[0], bad[1])
		}
	}
	s, _ := findSetting("health_check_interval")
	if v, err := parseValue(s, "  "); v != nil || err != nil {
		t.Errorf("empty should mean default: %v %v", v, err)
	}
}

func TestRolloutState(t *testing.T) {
	steady := service{Deployments: []deployment{{Status: "PRIMARY", RolloutState: "COMPLETED", RunningCount: 4, DesiredCount: 4}}}
	if s, done, failed := rolloutState(steady); !done || failed || s != "4/4 running" {
		t.Errorf("steady: %q %v %v", s, done, failed)
	}
	rolling := service{Deployments: []deployment{
		{Status: "PRIMARY", RolloutState: "IN_PROGRESS", RunningCount: 1, DesiredCount: 4, TaskDefinition: "arn:task-definition/clinic-booking:7"},
		{Status: "ACTIVE", RunningCount: 3},
	}}
	if s, done, _ := rolloutState(rolling); done || s != "new rev 7: 1/4 · old: 3" {
		t.Errorf("rolling: %q %v", s, done)
	}
	failed := service{Deployments: []deployment{{Status: "PRIMARY", RolloutState: "FAILED"}}}
	if _, _, f := rolloutState(failed); !f {
		t.Error("failed rollout not reported")
	}
}

func TestParseArgs(t *testing.T) {
	o, err := parse([]string{"deploy", "-y", "--set", "health_check_interval=10", "--set=autoscaling_enabled=true", "--fast"})
	if err != nil || o.mode != "deploy" || !o.yes || !o.fast || len(o.sets) != 2 {
		t.Fatalf("got %+v %v", o, err)
	}
	o, err = parse([]string{"fault", "kill-tasks", "2", "--label", "F2"})
	if err != nil || o.mode != "fault" || strings.Join(o.args, " ") != "kill-tasks 2 --label F2" {
		t.Fatalf("fault args not passed through: %+v %v", o, err)
	}
	if _, err := parse([]string{"launch"}); err == nil {
		t.Error("unknown mode accepted")
	}
}

func TestIsDataSource(t *testing.T) {
	cases := map[string]bool{
		"data.aws_iam_role.lab_role":                           true,
		"module.network.data.aws_availability_zones.available": true,
		`module.data.aws_dynamodb_table.this["slots"]`:         false,
		"module.data.aws_dynamodb_contributor_insights.this":   false,
		"module.cache.aws_elasticache_cluster.this":            false,
	}
	for addr, want := range cases {
		if got := isDataSource(addr); got != want {
			t.Errorf("isDataSource(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestFreePortNeverZero(t *testing.T) {
	// the verify step asks for "any free port" with 0; the port-forward must get a real one
	if p := freePort(0); p <= 0 {
		t.Fatalf("freePort(0) = %d, want a real port", p)
	}
	// a busy preferred port falls back to another free one
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	busy := l.Addr().(*net.TCPAddr).Port
	if p := freePort(busy); p == busy || p <= 0 {
		t.Fatalf("freePort(busy %d) = %d, want another free port", busy, p)
	}
}

func TestStopGroupReachesChildren(t *testing.T) {
	// like aws starting session-manager-plugin: a shell that starts a child, then waits
	cmd := exec.Command("sh", "-c", "sleep 60 & wait")
	ownGroup(cmd)
	if err := cmd.Start(); err != nil {
		t.Skip("no sh:", err)
	}
	time.Sleep(200 * time.Millisecond)
	if err := stopGroup(cmd, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	time.Sleep(100 * time.Millisecond)
	// no process may be left in the group, the child included
	if err := syscall.Kill(-cmd.Process.Pid, 0); err == nil {
		t.Fatal("a process of the group is still running after stopGroup")
	}
}

func TestLoadtestArgs(t *testing.T) {
	a := &App{run: &Runner{}, root: t.TempDir()}
	cmd, env, name := a.loadtestArgs([]string{"--name", "E1-4", "--shape", "step", "-e", "SEED_CLINICS=7"}, "http://alb")
	got := strings.Join(cmd, " ")
	if name != "E1-4" || !strings.Contains(got, "--host http://alb") || !strings.Contains(got, "--processes -1") {
		t.Fatalf("name=%q cmd=%q", name, got)
	}
	if _, ok := env["SEED_CLINICS"]; ok {
		t.Error("an explicit -e SEED_CLINICS must not be overridden")
	}
	cmd, _, _ = a.loadtestArgs([]string{"--host", "alb", "--processes", "1"}, "http://alb")
	if got := strings.Join(cmd, " "); got != "--host http://alb --processes 1" {
		t.Fatalf("--host alb / --processes kept as given: %q", got)
	}
}

func TestLoadtestSummary(t *testing.T) {
	dir := t.TempDir()
	csvData := "Type,Name,Request Count,Failure Count,Median Response Time,Requests/s,50%,95%,99%\n" +
		"GET,GET /x,10,0,3,1.0,3,5,7\n,Aggregated,2289,0,32,19.1,32,48,130\n"
	os.WriteFile(dir+"/locust_stats.csv", []byte(csvData), 0o644)
	os.WriteFile(dir+"/summary.json", []byte(`{"max_sustainable":{"users":90,"rps":4613.4,"p95_ms":21}}`), 0o644)
	rows := loadtestSummary(dir)
	all := fmt.Sprint(rows)
	for _, want := range []string{"2289 (0 failures)", "19.1 req/s", "p95 48 ms", "4613 req/s at 90 users"} {
		if !strings.Contains(all, want) {
			t.Errorf("summary is missing %q: %v", want, rows)
		}
	}
}

func TestAdmitterImageOnlyWithItsCode(t *testing.T) {
	a := &App{root: t.TempDir()}
	for _, img := range a.images(false) {
		if img.name == "admitter" {
			t.Fatal("no src/admitter yet: the admitter image must not be built")
		}
	}
	os.MkdirAll(a.path("src", "admitter"), 0o755)
	var found bool
	for _, img := range a.images(false) {
		if img.name == "admitter" {
			found = img.context == a.root && strings.HasSuffix(img.dockerfile, "infra/admitter/Dockerfile")
		}
	}
	if !found {
		t.Fatal("with src/admitter the admitter image is built from the repo root with infra/admitter/Dockerfile")
	}
}
