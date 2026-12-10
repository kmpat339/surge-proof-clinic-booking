package main

import (
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
)

var ansiRe = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)

// screen drives the model with the messages a deploy sends and returns the plain text.
func screen(t *testing.T, msgs ...tea.Msg) (*tuiModel, string) {
	t.Helper()
	m := newTUIModel(&TUI{title: "deploy", logPath: ".clinic/logs/deploy.log", onStop: func() {}})
	m.Update(tea.WindowSizeMsg{Width: 120, Height: 30})
	for _, msg := range msgs {
		m.Update(msg)
	}
	m.refresh()
	return m, ansiRe.ReplaceAllString(m.View(), "")
}

func TestTUILayout(t *testing.T) {
	m, s := screen(t,
		planMsg{titles: []string{"Preflight", "Terraform init", "Image repositories", "Images", "Plan", "Apply", "Rollout", "Verify"}},
		stepMsg{i: 0, title: "Preflight", why: "tools and AWS credentials"},
		lineMsg{kOK, "terraform 1.17.3, aws, docker, git"},
		stepMsg{i: 1, title: "Terraform init"},
		lineMsg{kCmd, "$ terraform -chdir=infra/terraform init -input=false -no-color"},
		lineMsg{kRaw, "Initializing provider plugins..."},
		stepMsg{i: 5, title: "Apply"},
		liveMsg{text: "terraform apply · 42/59 done · cache/aws_elasticache_cluster.this (1m10s)"},
	)
	for _, want := range []string{"surge-proof clinic", "deploy", "Steps", "✓ 1. Preflight", "✓ 2. Terraform init", "6. Apply", "○ 7. Rollout",
		"42/59 done", "Log", "[2/8] Terraform init", "$ terraform -chdir=infra/terraform init", "│ Initializing provider plugins", "q stop"} {
		if !strings.Contains(s, want) {
			t.Errorf("screen is missing %q", want)
		}
	}
	if lines := strings.Split(s, "\n"); len(lines) > 30 {
		t.Errorf("screen is %d lines, taller than the 30-line terminal", len(lines))
	}
	if m.running() != 5 {
		t.Errorf("running step = %d, want 5 (Apply)", m.running())
	}
	if os.Getenv("SHOW_TUI") != "" {
		t.Log("\n" + s)
	}
}

func TestTUIConfirmAndFinish(t *testing.T) {
	reply := make(chan bool, 1)
	m, s := screen(t,
		planMsg{titles: []string{"Plan", "Apply"}},
		stepMsg{i: 0, title: "Plan"},
		confirmMsg{q: "Apply these changes?", reply: reply},
	)
	if !strings.Contains(s, "Apply these changes?") || !strings.Contains(s, "y yes") {
		t.Fatalf("confirm dialog not shown:\n%s", s)
	}
	m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	select {
	case v := <-reply:
		if !v {
			t.Fatal("y answered no")
		}
	case <-time.After(time.Second):
		t.Fatal("no answer sent")
	}

	m.Update(stepMsg{i: 1, title: "Apply"})
	m.Update(finishMsg{err: errors.New("terraform apply: 1 resources failed")})
	m.refresh()
	s = ansiRe.ReplaceAllString(m.View(), "")
	for _, want := range []string{"✗ stopped", "✗ 2. Apply", "terraform apply: 1 resources failed", "q close"} {
		if !strings.Contains(s, want) {
			t.Errorf("finished screen is missing %q", want)
		}
	}
}

func TestTUIStopAsksFirst(t *testing.T) {
	stopped := false
	m := newTUIModel(&TUI{title: "deploy", onStop: func() { stopped = true }})
	m.Update(tea.WindowSizeMsg{Width: 100, Height: 25})
	if cmd := m.key(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")}); cmd != nil || !m.askStop {
		t.Fatal("q while running should ask before stopping")
	}
	m.key(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	if !stopped || !m.stopping {
		t.Fatal("y should stop the work")
	}
}

func TestTUILogWriter(t *testing.T) {
	tl := &TUI{quit: make(chan struct{})}
	close(tl.quit) // no program: send drops messages, we only check the splitting
	w := tuiLog{tl}
	if n, err := w.Write([]byte("partial")); n != 7 || err != nil {
		t.Fatal(n, err)
	}
	if tl.partial.String() != "partial" {
		t.Fatalf("partial line kept as %q", tl.partial.String())
	}
	w.Write([]byte(" line\nnext\x1b[32m ok\x1b[0m\n"))
	if tl.partial.Len() != 0 {
		t.Fatalf("finished lines left in buffer: %q", tl.partial.String())
	}
}
