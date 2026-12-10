package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseTargets(t *testing.T) {
	got, err := parseTargets("booking=clinic-booking:8080, raft=clinic-raft:9000")
	if err != nil {
		t.Fatal(err)
	}
	want := []target{{"booking", "clinic-booking", 8080}, {"raft", "clinic-raft", 9000}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	for _, bad := range []string{"", "booking", "booking=svc", "booking=svc:port", "=svc:80"} {
		if _, err := parseTargets(bad); err == nil {
			t.Errorf("parseTargets(%q) accepted a bad target", bad)
		}
	}
}

func TestWriteAtomicOnlyWhenChanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "booking.json")
	groups := []group{{Targets: []string{"10.30.11.5:8080"}, Labels: map[string]string{"az": "us-east-1a"}}}

	if changed, err := writeAtomic(path, groups); err != nil || !changed {
		t.Fatalf("first write: changed=%v err=%v, want a write", changed, err)
	}
	if changed, err := writeAtomic(path, groups); err != nil || changed {
		t.Fatalf("same content: changed=%v err=%v, want no write", changed, err)
	}
	if changed, err := writeAtomic(path, []group{}); err != nil || !changed {
		t.Fatalf("all tasks gone: changed=%v err=%v, want a write", changed, err)
	}
	if data, _ := os.ReadFile(path); string(data) != "[]" {
		t.Fatalf("empty task list wrote %q, want []", data)
	}
}
