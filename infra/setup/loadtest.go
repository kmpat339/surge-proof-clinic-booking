package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// ./setup.sh loadtest runs one Locust test from INSIDE us-east-1: a one-off Fargate task
// (infra/terraform/modules/loadgen) running locust/cloud.sh, which is locust/run.sh plus
// an upload of the results to S3. The wizard follows the task's log, then downloads the
// results into results/local/<name>-<UTC>/, the same folder a laptop run writes.
//
// The arguments are run.sh's: ./setup.sh loadtest --name E1-4tasks --shape step ...
// --host defaults to the deployed ALB, --processes to one per vCPU, and the slot table's
// size to the last ./setup.sh seed.

func (a *App) loadtest(ctx context.Context, args []string) error {
	const n = 5
	ui := a.ui
	ui.Plan([]string{"Preflight", "Load generator image", "Start the test in AWS", "Run", "Results"})
	ui.Header("Load test from inside AWS")

	ui.Step(1, n, "Preflight", "")
	id, err := a.ensureCreds(ctx)
	if err != nil {
		return err
	}
	outs, err := a.outputs(ctx)
	if err != nil || !a.stackRunning(ctx, outs) {
		return errors.New("nothing is deployed: ./setup.sh deploy first")
	}
	family, bucket := str(outs, "loadgen_task_family"), str(outs, "loadgen_bucket")
	if family == "" || bucket == "" {
		return errors.New("the load generator isn't deployed yet: run ./setup.sh deploy once (it adds it)")
	}
	cmd, env, name := a.loadtestArgs(args, str(outs, "alb_url"))
	ui.OK("run %q against %s", name, str(outs, "alb_url"))
	ui.Dim("locust/run.sh %s", strings.Join(cmd, " "))

	log, err := a.run.Log("loadtest")
	if err != nil {
		return err
	}
	defer log.Close()

	ui.Step(2, n, "Load generator image", "locust/ → ECR (only new layers are uploaded)")
	registry := fmt.Sprintf("%s.dkr.ecr.%s.amazonaws.com", id.Account, a.region)
	if err := a.pushLoadgen(ctx, log, registry); err != nil {
		return stepError(log, err)
	}

	ui.Step(3, n, "Start the test in AWS", "a one-off Fargate task in the public subnets")
	task, err := a.runLoadgenTask(ctx, outs, family, cmd, env)
	if err != nil {
		return stepError(log, err)
	}
	taskID := task[strings.LastIndex(task, "/")+1:]
	ui.OK("task %s", taskID)
	// stop the remote test if this wizard is stopped
	defer func() {
		if ctx.Err() != nil {
			stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, _ = a.run.Output(stopCtx, "", "aws", "ecs", "stop-task", "--cluster", str(outs, "cluster_name"),
				"--task", task, "--reason", "./setup.sh loadtest stopped", "--output", "json")
			ui.Warn("stopped the load generator task")
		}
	}()

	ui.Step(4, n, "Run", "Locust's output, from CloudWatch Logs")
	results, exit, err := a.followLoadgen(ctx, outs, task, taskID, log)
	if err != nil {
		return err
	}

	ui.Step(5, n, "Results", "")
	if results == "" {
		return fmt.Errorf("the test ended (exit %d) without uploading results; the log above shows why", exit)
	}
	local := a.path("results", "local", results[strings.LastIndex(results, "/")+1:])
	live := ui.Live("download " + results)
	if err := a.run.Run(ctx, log, "", nil, "aws", "s3", "cp", "--recursive", "--only-show-errors", results, local); err != nil {
		live.Stop(false, "")
		return stepError(log, err)
	}
	live.Stop(true, "%s", strings.TrimPrefix(local, a.root+"/"))
	rows := loadtestSummary(local)
	rows = append(rows, [2]string{"results", strings.TrimPrefix(local, a.root+"/")})
	ui.Box("Load test "+name, rows)
	if exit != 0 {
		return fmt.Errorf("locust exited with %d (results were still downloaded)", exit)
	}
	return nil
}

// loadtestArgs completes run.sh's arguments for a run inside AWS: --host is the ALB,
// --processes one per vCPU, and the seed size and git commit go in as environment.
func (a *App) loadtestArgs(args []string, alb string) (cmd []string, env map[string]string, name string) {
	name = "run"
	hasHost, hasProcesses := false, false
	seedSet := map[string]bool{}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--host" && i+1 < len(args):
			hasHost = true
			if args[i+1] == "alb" {
				args[i+1] = alb
			}
		case arg == "--name" && i+1 < len(args):
			name = args[i+1]
		case arg == "--processes":
			hasProcesses = true
		case arg == "-e" && i+1 < len(args):
			if k, _, ok := strings.Cut(args[i+1], "="); ok {
				seedSet[k] = true
			}
		}
	}
	cmd = append(cmd, args...)
	if !hasHost {
		cmd = append(cmd, "--host", alb)
	}
	if !hasProcesses {
		cmd = append(cmd, "--processes", "-1")
	}

	env = map[string]string{}
	if commit, _ := a.run.Output(context.Background(), "", "git", "rev-parse", "--short", "HEAD"); strings.TrimSpace(commit) != "" {
		env["COMMIT"] = strings.TrimSpace(commit)
	}
	// run.sh reads .clinic/seed.json on a laptop; inside AWS it gets the same size this way
	if s, ok := a.lastSeed(); ok {
		for k, v := range map[string]string{
			"SEED_CLINICS": fmt.Sprint(s.Clinics), "SEED_SLOTS_PER_TYPE": fmt.Sprint(s.SlotsPerType), "SEED_TYPES": s.Types,
		} {
			if !seedSet[k] {
				env[k] = v
			}
		}
	}
	return cmd, env, name
}

func (a *App) pushLoadgen(ctx context.Context, log *os.File, registry string) error {
	repo := registry + "/" + a.project + "-loadgen"
	live := a.ui.Live("image loadgen")
	if err := a.ecrLogin(ctx, log, registry); err != nil {
		live.Stop(false, "ECR login failed")
		return err
	}
	live.Set("building")
	if err := a.run.Run(ctx, log, "", nil, "docker", "build", "--platform", "linux/amd64", "--provenance=false",
		"-t", repo+":latest", a.path("locust")); err != nil {
		live.Stop(false, "build failed")
		return err
	}
	live.Set("pushing")
	if err := a.run.Run(ctx, log, "", nil, "docker", "push", repo+":latest"); err != nil {
		live.Stop(false, "push failed")
		return err
	}
	live.Stop(true, "%s:latest", a.project+"-loadgen")
	return nil
}

func (a *App) runLoadgenTask(ctx context.Context, outs map[string]tfOutput, family string, cmd []string, env map[string]string) (string, error) {
	var envList []map[string]string
	for k, v := range env {
		envList = append(envList, map[string]string{"name": k, "value": v})
	}
	overrides, _ := json.Marshal(map[string]any{
		"containerOverrides": []map[string]any{{"name": "locust", "command": cmd, "environment": envList}},
	})
	network, _ := json.Marshal(map[string]any{
		"awsvpcConfiguration": map[string]any{
			"subnets":        strList(outs, "public_subnet_ids"),
			"securityGroups": []string{str(outs, "loadgen_security_group_id")},
			// a public IP: load traffic goes out through the internet gateway, not the NAT
			"assignPublicIp": "ENABLED",
		},
	})
	out, err := a.run.Output(ctx, "", "aws", "ecs", "run-task", "--cluster", str(outs, "cluster_name"),
		"--task-definition", family, "--launch-type", "FARGATE", "--count", "1",
		"--network-configuration", string(network), "--overrides", string(overrides), "--output", "json")
	if err != nil {
		return "", err
	}
	var doc struct {
		Tasks []struct {
			TaskArn string `json:"taskArn"`
		} `json:"tasks"`
		Failures []struct {
			Reason string `json:"reason"`
		} `json:"failures"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		return "", err
	}
	if len(doc.Tasks) == 0 {
		reason := "no task started"
		if len(doc.Failures) > 0 {
			reason = doc.Failures[0].Reason
		}
		return "", errors.New(reason)
	}
	return doc.Tasks[0].TaskArn, nil
}

// followLoadgen streams the task's log into the log pane until it stops, and returns
// the S3 location cloud.sh printed ("RESULTS s3://...") and Locust's exit code.
// Every line also goes to .clinic/logs/loadtest.log, so the run's output is kept.
func (a *App) followLoadgen(ctx context.Context, outs map[string]tfOutput, task, taskID string, log io.Writer) (results string, exit int, err error) {
	cluster, group := str(outs, "cluster_name"), str(outs, "loadgen_log_group")
	stream := "locust/locust/" + taskID
	token, last, status := "", "", "PROVISIONING"
	live := a.ui.Live("load test")

	readLogs := func() int {
		args := []string{"logs", "get-log-events", "--log-group-name", group, "--log-stream-name", stream,
			"--start-from-head", "--output", "json"}
		if token != "" {
			args = append(args, "--next-token", token)
		}
		out, err := a.run.Output(ctx, "", "aws", args...)
		if err != nil {
			return 0 // the stream appears a few seconds after the container starts
		}
		var doc struct {
			Events []struct {
				Message string `json:"message"`
			} `json:"events"`
			Next string `json:"nextForwardToken"`
		}
		if json.Unmarshal([]byte(out), &doc) != nil {
			return 0
		}
		token = doc.Next
		for _, e := range doc.Events {
			fmt.Fprintln(a.ui.Log(), e.Message)
			fmt.Fprintln(log, e.Message)
			last = e.Message
			if strings.HasPrefix(e.Message, "RESULTS s3://") {
				results = strings.TrimSpace(strings.TrimPrefix(e.Message, "RESULTS "))
			}
		}
		return len(doc.Events)
	}

	for {
		readLogs()
		out, err := a.run.Output(ctx, "", "aws", "ecs", "describe-tasks", "--cluster", cluster, "--tasks", task, "--output", "json")
		if err != nil {
			// keep waiting: the test runs on in AWS, and once ./setup.sh creds has saved a new
			// session this picks up its logs and results. Just don't pretend all is well.
			status = "AWS calls failing (Learner Lab session over? run ./setup.sh creds; the test keeps running)"
		} else {
			var doc struct {
				Tasks []struct {
					LastStatus    string `json:"lastStatus"`
					StoppedReason string `json:"stoppedReason"`
					Containers    []struct {
						ExitCode *int   `json:"exitCode"`
						Reason   string `json:"reason"`
					} `json:"containers"`
				} `json:"tasks"`
			}
			if json.Unmarshal([]byte(out), &doc) == nil && len(doc.Tasks) > 0 {
				t := doc.Tasks[0]
				status = t.LastStatus
				if status == "STOPPED" {
					// CloudWatch can lag a few seconds: read until the RESULTS line or quiet
					for i := 0; i < 6 && results == ""; i++ {
						time.Sleep(3 * time.Second)
						readLogs()
					}
					if len(t.Containers) > 0 && t.Containers[0].ExitCode != nil {
						exit = *t.Containers[0].ExitCode
					} else {
						exit = -1
						a.ui.Err("the task stopped without running: %s %s", t.StoppedReason, func() string {
							if len(t.Containers) > 0 {
								return t.Containers[0].Reason
							}
							return ""
						}())
					}
					live.Stop(exit == 0, "exit %d", exit)
					return results, exit, nil
				}
			}
		}
		line := last
		if len(line) > 80 {
			line = line[:80] + "…"
		}
		live.Set("%s · %s", strings.ToLower(status), line)
		select {
		case <-ctx.Done():
			live.Stop(false, "stopped")
			return "", -1, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// loadtestSummary reads the downloaded run: Locust's totals and, for the step shape,
// the max sustainable step.
func loadtestSummary(dir string) [][2]string {
	var rows [][2]string
	if f, err := os.Open(dir + "/locust_stats.csv"); err == nil {
		defer f.Close()
		recs, _ := csv.NewReader(f).ReadAll()
		if len(recs) > 1 {
			col := map[string]int{}
			for i, h := range recs[0] {
				col[h] = i
			}
			for _, r := range recs[1:] {
				if r[col["Name"]] != "Aggregated" {
					continue
				}
				get := func(k string) string {
					if i, ok := col[k]; ok && i < len(r) {
						return r[i]
					}
					return "?"
				}
				rows = append(rows,
					[2]string{"requests", fmt.Sprintf("%s (%s failures)", get("Request Count"), get("Failure Count"))},
					[2]string{"throughput", get("Requests/s") + " req/s"},
					[2]string{"latency", fmt.Sprintf("p50 %s ms · p95 %s ms · p99 %s ms", get("50%"), get("95%"), get("99%"))},
				)
			}
		}
	}
	if data, err := os.ReadFile(dir + "/summary.json"); err == nil {
		var s struct {
			Max *struct {
				Users int     `json:"users"`
				RPS   float64 `json:"rps"`
				P95   float64 `json:"p95_ms"`
			} `json:"max_sustainable"`
		}
		if json.Unmarshal(data, &s) == nil && s.Max != nil {
			rows = append(rows, [2]string{"max sustainable", fmt.Sprintf("%.0f req/s at %d users (p95 %.0f ms)", s.Max.RPS, s.Max.Users, s.Max.P95)})
		}
	}
	return rows
}
