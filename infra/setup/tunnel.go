package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Grafana and Prometheus are private: no load balancer, no public address. They are
// opened from a laptop with an SSM port-forward into the monitoring task (ECS Exec),
// which needs the AWS session-manager-plugin and nothing open to the internet.

const installPlugin = `the AWS session-manager-plugin is needed to open Grafana privately. Install it once:
    curl -fsSL "https://s3.amazonaws.com/session-manager-downloads/plugin/latest/ubuntu_64bit/session-manager-plugin.deb" -o /tmp/smp.deb && sudo dpkg -i /tmp/smp.deb
  (macOS: brew install --cask session-manager-plugin)`

func hasPlugin() bool {
	_, err := exec.LookPath("session-manager-plugin")
	return err == nil
}

// monitoringPublic: the backup setting that puts Grafana behind the ALB instead.
func monitoringPublic(outs map[string]tfOutput) bool {
	return string(outs["monitoring_public"].Value) == "true"
}

// ssmTarget is the SSM address of the running monitoring task, "ecs:<cluster>_<task>_<runtime>".
// It waits until the task's ECS Exec agent is running (it starts a few seconds after the task).
func (a *App) ssmTarget(ctx context.Context, outs map[string]tfOutput) (string, error) {
	cluster, svc := str(outs, "cluster_name"), str(outs, "monitoring_service_name")
	deadline := time.Now().Add(2 * time.Minute)
	for {
		target, why, err := a.findTarget(ctx, cluster, svc)
		if err != nil || target != "" {
			return target, err
		}
		if time.Now().After(deadline) {
			return "", errors.New(why)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func (a *App) findTarget(ctx context.Context, cluster, svc string) (target, why string, err error) {
	out, err := a.run.Output(ctx, "", "aws", "ecs", "list-tasks", "--cluster", cluster, "--service-name", svc,
		"--desired-status", "RUNNING", "--query", "taskArns", "--output", "json")
	if err != nil {
		return "", "", err
	}
	var arns []string
	if json.Unmarshal([]byte(out), &arns) != nil || len(arns) == 0 {
		return "", "the monitoring task isn't running (./setup.sh status)", nil
	}
	out, err = a.run.Output(ctx, "", "aws", "ecs", "describe-tasks", "--cluster", cluster, "--tasks", arns[0], "--output", "json")
	if err != nil {
		return "", "", err
	}
	var doc struct {
		Tasks []struct {
			EnableExecuteCommand bool `json:"enableExecuteCommand"`
			Containers           []struct {
				Name          string `json:"name"`
				RuntimeID     string `json:"runtimeId"`
				ManagedAgents []struct {
					Name       string `json:"name"`
					LastStatus string `json:"lastStatus"`
				} `json:"managedAgents"`
			} `json:"containers"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil || len(doc.Tasks) == 0 {
		return "", "", fmt.Errorf("describe the monitoring task: %v", err)
	}
	task := doc.Tasks[0]
	if !task.EnableExecuteCommand {
		return "", "", errors.New("the monitoring task was started without ECS Exec; ./setup.sh deploy replaces it")
	}
	for _, c := range task.Containers {
		if c.Name != "grafana" {
			continue
		}
		for _, ag := range c.ManagedAgents {
			if ag.Name == "ExecuteCommandAgent" && ag.LastStatus == "RUNNING" {
				taskID := arns[0][strings.LastIndex(arns[0], "/")+1:]
				return fmt.Sprintf("ecs:%s_%s_%s", cluster, taskID, c.RuntimeID), "", nil
			}
		}
	}
	return "", "the ECS Exec agent in the monitoring task isn't running yet", nil
}

// tunnel is one port-forward: localhost:local -> the task's port remote.
type tunnel struct {
	cmd   *exec.Cmd
	local int
	out   bytes.Buffer
	done  chan error
}

// openTunnel starts a port-forward and waits until localhost:local accepts connections.
// All containers in the task share one network, so the Grafana container's agent
// reaches Prometheus on :9090 too.
func (a *App) openTunnel(ctx context.Context, target string, remote, local int) (*tunnel, error) {
	t := &tunnel{local: local, done: make(chan error, 1)}
	params := fmt.Sprintf(`{"portNumber":["%d"],"localPortNumber":["%d"]}`, remote, local)
	t.cmd = a.run.command(ctx, "", "aws", "ssm", "start-session", "--target", target,
		"--document-name", "AWS-StartPortForwardingSession", "--parameters", params)
	t.cmd.Stdout, t.cmd.Stderr = &t.out, &t.out
	// stop the whole process group (aws and the session-manager-plugin it starts)
	ownGroup(t.cmd)
	t.cmd.Cancel = func() error { return stopGroup(t.cmd, syscall.SIGINT) }
	if err := t.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { t.done <- t.cmd.Wait() }()

	addr := fmt.Sprintf("127.0.0.1:%d", local)
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-t.done:
			return nil, fmt.Errorf("port-forward to :%d ended: %v\n%s", remote, err, ssmHint(t.out.String()))
		case <-time.After(500 * time.Millisecond):
		}
		if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			c.Close()
			return t, nil
		}
	}
	t.close()
	return nil, fmt.Errorf("port-forward to :%d didn't open within 45 s\n%s", remote, ssmHint(t.out.String()))
}

func (t *tunnel) close() {
	if t == nil || t.cmd.Process == nil {
		return
	}
	_ = stopGroup(t.cmd, syscall.SIGINT) // an interrupt: the plugin ends the SSM session cleanly
	select {
	case <-t.done:
	case <-time.After(5 * time.Second):
		_ = stopGroup(t.cmd, syscall.SIGKILL)
	}
}

// ssmHint turns the common SSM failures into what to do about them.
func ssmHint(out string) string {
	out = strings.TrimSpace(out)
	switch {
	case strings.Contains(out, "AccessDenied"), strings.Contains(out, "not authorized"):
		return out + "\n  Learner Lab may not allow SSM sessions. Backup: ./setup.sh deploy --set monitoring_public=true (Grafana behind the ALB, your IP only)"
	case strings.Contains(out, "TargetNotConnected"):
		return out + "\n  The task's ECS Exec agent can't reach SSM yet; wait a minute and try again"
	}
	return out
}

// freePort returns preferred if it is free on this laptop, otherwise (or for 0) a real
// free port. Never 0: the port-forward must be told the exact port we then dial.
func freePort(preferred int) int {
	if preferred > 0 {
		if l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", preferred)); err == nil {
			l.Close()
			return preferred
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return preferred
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// openMonitoring opens Grafana (:3000) and Prometheus (:9090) on this laptop and returns
// their local URLs and a function that closes both tunnels.
func (a *App) openMonitoring(ctx context.Context, outs map[string]tfOutput, grafanaPort, promPort int) (graf, prom string, closeAll func(), err error) {
	if !hasPlugin() {
		return "", "", nil, errors.New(installPlugin)
	}
	target, err := a.ssmTarget(ctx, outs)
	if err != nil {
		return "", "", nil, err
	}
	g, err := a.openTunnel(ctx, target, 3000, freePort(grafanaPort))
	if err != nil {
		return "", "", nil, err
	}
	p, err := a.openTunnel(ctx, target, 9090, freePort(promPort))
	if err != nil {
		g.close()
		return "", "", nil, err
	}
	return fmt.Sprintf("http://localhost:%d", g.local), fmt.Sprintf("http://localhost:%d", p.local),
		func() { g.close(); p.close() }, nil
}

// grafana is ./setup.sh grafana: open both, print where, keep them open until Ctrl+C.
func (a *App) grafana(ctx context.Context) error {
	ui := a.ui
	ui.Header("Grafana and Prometheus")
	if _, err := a.ensureCreds(ctx); err != nil {
		return err
	}
	outs, err := a.outputs(ctx)
	if err != nil || !a.stackRunning(ctx, outs) {
		return errors.New("nothing is deployed: ./setup.sh deploy first")
	}
	pw := str(outs, "grafana_admin_password")
	if monitoringPublic(outs) {
		ui.Box("Monitoring (public backup mode)", [][2]string{
			{"Grafana", str(outs, "grafana_url") + sDim.Render("   user admin")},
			{"password", pw},
			{"Prometheus", str(outs, "prometheus_url")},
		})
		return nil
	}

	live := ui.Live("opening a private port-forward to the monitoring task")
	graf, prom, closeAll, err := a.openMonitoring(ctx, outs, 3000, 9090)
	if err != nil {
		live.Stop(false, "")
		return err
	}
	defer closeAll()
	live.Stop(true, "open")
	ui.Box("Monitoring (private, only on this laptop)", [][2]string{
		{"Grafana", graf + sDim.Render("   user admin")},
		{"password", pw},
		{"Prometheus", prom},
		{"close", "Enter (or Ctrl+C)"},
	})
	// Enter closes just the port-forward, so the menu comes back; Ctrl+C ends everything
	enter := make(chan struct{})
	go func() {
		bufio.NewReader(os.Stdin).ReadString('\n')
		close(enter)
	}()
	select {
	case <-enter:
	case <-ctx.Done():
	}
	ui.Dim("closing the port-forward")
	return nil
}
