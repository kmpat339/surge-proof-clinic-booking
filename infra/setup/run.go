package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Runner runs the external tools (terraform, aws, docker, the experiment scripts).
// Each step writes everything it ran and printed to .clinic/logs/<step>.log; a failed
// step points at that log and prints its last lines.
type Runner struct {
	root   string    // repository root
	logDir string    // .clinic/logs
	env    []string  // added to every command's environment
	mirror io.Writer // also gets Run's output and every command line (the TUI's log pane); nil = none
}

func newRunner(root string, env []string) (*Runner, error) {
	logDir := filepath.Join(root, ".clinic", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return nil, err
	}
	return &Runner{root: root, logDir: logDir, env: env}, nil
}

// Log opens (and truncates) the log for one step.
func (r *Runner) Log(step string) (*os.File, error) {
	return os.Create(filepath.Join(r.logDir, step+".log"))
}

func (r *Runner) command(ctx context.Context, dir, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	if cmd.Dir == "" {
		cmd.Dir = r.root
	}
	cmd.Env = append(os.Environ(), r.env...)
	// Stopping sends an interrupt, not a kill: Terraform then finishes its current call,
	// saves its state and releases its lock. Killed only if it is still running 90 s later.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 90 * time.Second
	return cmd
}

// header records the command line in the log (and the log pane).
func (r *Runner) header(log io.Writer, name string, args []string) {
	line := fmt.Sprintf("$ %s %s\n", name, strings.Join(redact(args), " "))
	fmt.Fprint(log, "\n"+line)
	if r.mirror != nil {
		fmt.Fprint(r.mirror, line)
	}
}

// Output runs a command and returns its stdout. On failure the error carries stderr.
func (r *Runner) Output(ctx context.Context, dir, name string, args ...string) (string, error) {
	cmd := r.command(ctx, dir, name, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return string(out), fmt.Errorf("%s %s: %s", name, firstArg(args), lastLines(msg, 6))
	}
	return string(out), nil
}

// Run runs a command with stdout and stderr going to log (and stdin from in, if set).
func (r *Runner) Run(ctx context.Context, log io.Writer, dir string, in io.Reader, name string, args ...string) error {
	cmd := r.command(ctx, dir, name, args...)
	r.header(log, name, args)
	out := log
	if r.mirror != nil {
		out = io.MultiWriter(log, r.mirror)
	}
	cmd.Stdout, cmd.Stderr, cmd.Stdin = out, out, in
	return cmd.Run()
}

// Stream runs a command, handing each stdout line to onLine and copying it to log;
// stderr goes to log only.
func (r *Runner) Stream(ctx context.Context, log io.Writer, dir string, onLine func(string), name string, args ...string) error {
	cmd := r.command(ctx, dir, name, args...)
	r.header(log, name, args)
	cmd.Stderr = log
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024) // terraform JSON lines can be long
	for sc.Scan() {
		line := sc.Text()
		fmt.Fprintln(log, line)
		onLine(line)
	}
	return cmd.Wait()
}

// Attach runs a command on the user's terminal (for the experiment scripts).
func (r *Runner) Attach(ctx context.Context, name string, args ...string) error {
	cmd := r.command(ctx, "", name, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	return cmd.Run()
}

// exitCode is the process exit code of err, or -1.
func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

// stepError points at the step's log and shows its last lines.
func stepError(log *os.File, err error) error {
	if log == nil {
		return err
	}
	log.Sync()
	data, _ := os.ReadFile(log.Name())
	return fmt.Errorf("%w\n\n%s\n\nfull log: %s", err, indent(lastLines(string(data), 15)), log.Name())
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func indent(s string) string {
	return "    " + strings.ReplaceAll(s, "\n", "\n    ")
}

func firstArg(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return args[0]
}

// redact hides values that must never land in a log file.
func redact(args []string) []string {
	out := make([]string, len(args))
	for i, a := range args {
		if strings.Contains(strings.ToLower(a), "password") || strings.Contains(strings.ToLower(a), "secret") {
			a = "<redacted>"
		}
		out[i] = a
	}
	return out
}
