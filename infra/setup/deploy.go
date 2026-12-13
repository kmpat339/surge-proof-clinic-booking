package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"
)

// deploy creates the stack, or updates only what changed on a running one:
//
//	preflight -> init -> repositories -> images -> plan -> apply -> rollout -> verify
func (a *App) deploy(ctx context.Context) error {
	const n = 8
	ui := a.ui
	ui.Plan([]string{"Preflight", "Terraform init", "Image repositories", "Images", "Plan", "Apply", "Rollout", "Verify"})
	ui.Header("Deploy")

	ui.Step(1, n, "Preflight", "tools and AWS credentials")
	if err := a.preflight(ctx); err != nil {
		return err
	}
	id, err := a.ensureCreds(ctx)
	if err != nil {
		return err
	}
	ui.OK("AWS: %s", id.who())
	if err := a.applySets(a.opts.sets); err != nil {
		return err
	}
	if s, _ := a.loadSettings(); s["waiting_room_enabled"] == true && !a.hasAdmitter() {
		return errors.New("waiting_room_enabled needs the admission worker, but src/admitter isn't in this checkout yet (Milena's code): pull main, or --set waiting_room_enabled=false")
	}

	log, err := a.run.Log("deploy")
	if err != nil {
		return err
	}
	defer log.Close()

	ui.Step(2, n, "Terraform init", "providers and modules")
	live := ui.Live("terraform init")
	if err := a.tfInit(ctx, log); err != nil {
		live.Stop(false, "")
		return stepError(log, err)
	}
	live.Stop(true, "")
	outs, _ := a.outputs(ctx)
	running := a.stackRunning(ctx, outs)
	if running {
		ui.OK("stack is running: only what changed is updated, running services keep their tasks")
	} else {
		ui.Info("no running stack: everything is created (about 10 minutes)")
	}

	ui.Step(3, n, "Image repositories", "ECR has to exist before images can be pushed")
	if a.inState(ctx, `module.ecr.aws_ecr_repository.this["`+a.project+`-booking"]`) {
		ui.OK("already there")
	} else {
		ps, changed, err := a.tfPlan(ctx, log, "plan repositories", "-target=module.ecr")
		if err != nil {
			return stepError(log, err)
		}
		if changed {
			if err := a.tfApply(ctx, log, "create repositories", ps.total(), a.path(".clinic", "plan.tfplan")); err != nil {
				return stepError(log, err)
			}
		}
	}
	registry := fmt.Sprintf("%s.dkr.ecr.%s.amazonaws.com", id.Account, a.region)

	ui.Step(4, n, "Images", "build everything, push only what changed")
	if a.useSmoke() {
		ui.Warn("no Dockerfile at the repo root yet: the smoke-test server stands in for the booking service")
	}
	if err := a.ecrLogin(ctx, log, registry); err != nil {
		return stepError(log, err)
	}
	tags, bookingChanged, err := a.buildImages(ctx, log, registry, a.runningTags(ctx, outs))
	if err != nil {
		return stepError(log, err)
	}
	if err := a.saveImageTags(tags); err != nil {
		return err
	}

	ui.Step(5, n, "Plan", "what Terraform will create or change")
	vars, maxPercent, count := a.deployVars(ctx, outs, running)
	ps, changed, err := a.tfPlan(ctx, log, "terraform plan", vars...)
	if err != nil {
		return stepError(log, err)
	}
	if changed {
		a.showPlan(ps)
		if err := a.confirm("Apply these changes?"); err != nil {
			return err
		}
	}

	ui.Step(6, n, "Apply", "")
	if changed {
		if err := a.tfApply(ctx, log, "terraform apply", ps.total(), a.path(".clinic", "plan.tfplan")); err != nil {
			return stepError(log, err)
		}
	} else {
		ui.OK("nothing to apply")
	}

	ui.Step(7, n, "Rollout", rolloutWhy(running && bookingChanged, a.opts.fast, count, maxPercent))
	outs, err = a.outputs(ctx)
	if err != nil {
		return err
	}
	if err := a.applyDesiredCount(ctx, outs); err != nil {
		return err
	}
	if err := a.watchRollout(ctx, outs, tags["booking"]); err != nil {
		return err
	}

	ui.Step(8, n, "Verify", "from this laptop, through the ALB")
	if err := a.verify(ctx, outs); err != nil {
		return err
	}
	a.summary(ctx, outs)
	return nil
}

func rolloutWhy(update, fast bool, count, maxPercent int) string {
	switch {
	case !update:
		return "waiting for the services to be healthy"
	case fast:
		return "all booking tasks at once"
	default:
		return fmt.Sprintf("one task at a time (%d tasks, max %d%% during the update)", count, maxPercent)
	}
}

// applyDesiredCount sets the booking task count to the desired_count setting. ECS ignores
// the count after the first apply (so autoscaling can own it), so the wizard applies it
// here instead. Skipped when autoscaling is on, or when desired_count isn't set.
func (a *App) applyDesiredCount(ctx context.Context, outs map[string]tfOutput) error {
	settings, _ := a.loadSettings()
	want, ok := settings["desired_count"].(float64)
	if !ok || want < 1 {
		return nil
	}
	if on, _ := settings["autoscaling_enabled"].(bool); on {
		a.ui.Dim("autoscaling is on: it owns the task count, desired_count is not applied")
		return nil
	}
	cluster, svc := str(outs, "cluster_name"), str(outs, "service_name")
	svcs, err := a.describeServices(ctx, cluster, svc)
	if err != nil {
		return err
	}
	if have := svcs[svc].DesiredCount; have != int(want) {
		a.ui.Info("booking tasks %d → %d (desired_count)", have, int(want))
		_, err := a.run.Output(ctx, "", "aws", "ecs", "update-service", "--cluster", cluster, "--service", svc,
			"--desired-count", fmt.Sprint(int(want)), "--output", "json")
		return err
	}
	return nil
}

// stackRunning: Terraform has outputs for the booking service and ECS still has it.
func (a *App) stackRunning(ctx context.Context, outs map[string]tfOutput) bool {
	cluster, svc := str(outs, "cluster_name"), str(outs, "service_name")
	if cluster == "" || svc == "" {
		return false
	}
	svcs, err := a.describeServices(ctx, cluster, svc)
	if err != nil {
		return false
	}
	_, ok := svcs[svc]
	return ok
}

// deployVars are the settings worked out at deploy time:
//   - deployment_max_percent: exactly one extra booking task during an update.
//     ECS allows floor(count x max% / 100) tasks, so max% = 100 + ceil(100 / count).
//   - operator_cidrs: in the public backup mode, this laptop's IP unless the settings set it.
func (a *App) deployVars(ctx context.Context, outs map[string]tfOutput, running bool) ([]string, int, int) {
	settings, _ := a.loadSettings()
	count := 1
	if v, ok := settings["desired_count"].(float64); ok && v >= 1 {
		count = int(v)
	}
	// The rollout runs at the running count or, once applyDesiredCount has run, at the
	// saved one. Size max% for the smaller: 120% fits 5 tasks (6) but not 4 (4.8 -> 4,
	// no room for a new task, and the rollout waits forever).
	smallest := count
	if running {
		if svcs, err := a.describeServices(ctx, str(outs, "cluster_name"), str(outs, "service_name")); err == nil {
			if s, ok := svcs[str(outs, "service_name")]; ok && s.DesiredCount >= 1 {
				count = s.DesiredCount
				smallest = min(smallest, count)
			}
		}
	}
	maxPercent := 200
	if !a.opts.fast {
		maxPercent = min(200, 100+(100+smallest-1)/smallest)
	}
	vars := []string{"-var", fmt.Sprintf("deployment_max_percent=%d", maxPercent)}

	// only the public backup mode opens the ALB to an IP; private monitoring needs none
	if public, _ := settings["monitoring_public"].(bool); public && settings["operator_cidrs"] == nil {
		if ip := publicIP(ctx); ip != "" {
			vars = append(vars, "-var", fmt.Sprintf(`operator_cidrs=["%s/32"]`, ip))
			a.ui.Dim("Grafana/Prometheus open to this laptop's IP %s/32", ip)
		} else {
			a.ui.Warn("couldn't find this laptop's public IP; Grafana stays closed until operator_cidrs is set")
		}
	}
	return vars, maxPercent, count
}

func publicIP(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://checkip.amazonaws.com", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64))
	ip := strings.TrimSpace(string(b))
	for _, c := range ip {
		if (c < '0' || c > '9') && c != '.' {
			return ""
		}
	}
	return ip
}

// confirm asks before changing anything, unless --yes.
func (a *App) confirm(question string) error {
	if a.opts.yes {
		return nil
	}
	return a.ui.Confirm(question)
}

// watchRollout follows both services until every task runs the newest version. During a
// one-at-a-time update it shows new vs old tasks. A version that never becomes healthy
// is rolled back by ECS's circuit breaker; that is reported as a failure.
func (a *App) watchRollout(ctx context.Context, outs map[string]tfOutput, bookingTag string) error {
	cluster, booking, mon, tg := str(outs, "cluster_name"), str(outs, "service_name"), str(outs, "monitoring_service_name"), str(outs, "target_group_arn")
	services := []string{booking, mon}
	if adm := str(outs, "admitter_service_name"); adm != "" {
		services = append(services, adm) // 0/0 while the waiting room is off
	}
	live := a.ui.Live("services")
	deadline := time.Now().Add(30 * time.Minute)
	for {
		svcs, err := a.describeServices(ctx, cluster, services...)
		if err != nil {
			live.Stop(false, "")
			return err
		}
		doneAll := true
		var parts []string
		for _, name := range services {
			s, ok := svcs[name]
			if !ok {
				doneAll = false
				continue
			}
			label := strings.TrimPrefix(name, a.project+"-")
			state, done, failed := rolloutState(s)
			if failed {
				live.Stop(false, "%s: the new version never became healthy and ECS rolled it back", label)
				return fmt.Errorf("%s rollout failed. Look at the log group /ecs/%s and ./setup.sh status", label, name)
			}
			doneAll = doneAll && done
			parts = append(parts, label+" "+state)
		}
		// done also means the ALB has exactly the booking task count healthy (nothing draining)
		if tg != "" {
			h, total := a.targetHealth(ctx, tg)
			if total > 0 {
				parts = append(parts, fmt.Sprintf("ALB: %d/%d healthy", h, total))
			}
			if s, ok := svcs[booking]; ok && (h != s.DesiredCount || total != s.DesiredCount) {
				doneAll = false
			}
		}
		live.Set("%s", strings.Join(parts, " · "))
		if doneAll {
			break
		}
		if time.Now().After(deadline) {
			live.Stop(false, "still not stable after 30 minutes")
			return errors.New("rollout timed out; ./setup.sh status shows where it is stuck")
		}
		select {
		case <-ctx.Done():
			live.Stop(false, "")
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	live.Stop(true, "all tasks on the newest version")

	// The circuit breaker can complete a rollback that looks "stable": check what runs
	if svcs, err := a.describeServices(ctx, cluster, booking); err == nil && bookingTag != "" {
		if got := a.containerTags(ctx, svcs[booking].TaskDef)["booking"]; got != "" && got != bookingTag {
			return fmt.Errorf("booking runs %s, not the new %s: ECS rolled the new version back. Check /ecs/%s", got, bookingTag, booking)
		}
	}
	return nil
}

// rolloutState describes one service: "3/4 running" or "new rev 7: 2/4 · old: 2".
func rolloutState(s service) (state string, done, failed bool) {
	var primary *deployment
	old := 0
	for i := range s.Deployments {
		d := &s.Deployments[i]
		if d.Status == "PRIMARY" {
			primary = d
		} else {
			old += d.RunningCount
		}
	}
	if primary == nil {
		return "starting", false, false
	}
	if primary.RolloutState == "FAILED" {
		return "failed", false, true
	}
	if old > 0 || len(s.Deployments) > 1 {
		return fmt.Sprintf("new rev %s: %d/%d · old: %d", revision(primary.TaskDefinition), primary.RunningCount, primary.DesiredCount, old), false, false
	}
	done = primary.RolloutState == "COMPLETED" && primary.RunningCount == primary.DesiredCount
	return fmt.Sprintf("%d/%d running", primary.RunningCount, primary.DesiredCount), done, false
}

func (a *App) targetHealth(ctx context.Context, tg string) (healthy, total int) {
	out, err := a.run.Output(ctx, "", "aws", "elbv2", "describe-target-health", "--target-group-arn", tg, "--output", "json")
	if err != nil {
		return 0, 0
	}
	var doc struct {
		Targets []struct {
			TargetHealth struct {
				State string `json:"State"`
			} `json:"TargetHealth"`
		} `json:"TargetHealthDescriptions"`
	}
	if json.Unmarshal([]byte(out), &doc) != nil {
		return 0, 0
	}
	for _, t := range doc.Targets {
		total++
		if t.TargetHealth.State == "healthy" {
			healthy++
		}
	}
	return healthy, total
}

// ---- verify

// verify checks, from this laptop: the API answers; with the smoke server, that tasks
// reach DynamoDB, Redis and SQS; Prometheus sees every booking task; Grafana answers,
// has its dashboard, and can read CloudWatch.
func (a *App) verify(ctx context.Context, outs map[string]tfOutput) error {
	api := str(outs, "alb_url")
	live := a.ui.Live("booking API " + api + "/health")
	if err := waitHTTP(ctx, api+"/health", 6*time.Minute, func(n int) { live.Set("waiting for the ALB's DNS name (try %d)", n) }); err != nil {
		live.Stop(false, "no answer")
		return fmt.Errorf("the booking API never answered: %w", err)
	}
	live.Stop(true, "200 OK")

	if a.useSmoke() {
		a.verifySmoke(ctx, api)
	} else {
		a.verifyAPI(ctx, api)
	}

	// Monitoring is private: reach it through a short port-forward (or the ALB in backup mode)
	graf, prom := str(outs, "grafana_url"), str(outs, "prometheus_url")
	if !monitoringPublic(outs) {
		if !hasPlugin() {
			a.ui.Warn("monitoring not checked: %s", installPlugin)
			return nil
		}
		live = a.ui.Live("port-forward to the monitoring task (private)")
		var closeAll func()
		var err error
		graf, prom, closeAll, err = a.openMonitoring(ctx, outs, freePort(0), freePort(0))
		if err != nil {
			live.Stop(false, "")
			a.ui.Warn("monitoring not checked: %v", err)
			return nil
		}
		defer closeAll()
		live.Stop(true, "open")
	}

	// Prometheus: does discovery find every booking task, and are they scraped?
	want := 0
	if svcs, err := a.describeServices(ctx, str(outs, "cluster_name"), str(outs, "service_name")); err == nil {
		want = svcs[str(outs, "service_name")].RunningCount
	}
	live = a.ui.Live("Prometheus scrapes every booking task")
	up, total := 0, 0
	for i := 0; i < 18; i++ { // discovery polls every 10 s, Prometheus scrapes every 5 s
		up, total = promTargets(ctx, prom)
		live.Set("%d/%d booking tasks up (want %d)", up, total, want)
		if total > 0 && up == want {
			break
		}
		time.Sleep(5 * time.Second)
	}
	if total > 0 && up == want {
		live.Stop(true, "%d/%d up", up, want)
	} else {
		live.Stop(false, "%d/%d up", up, want)
		a.ui.Warn("Prometheus → Status → Targets shows why (./setup.sh grafana opens it)")
	}

	a.verifyGrafana(ctx, graf, str(outs, "grafana_admin_password"))
	return nil
}

func (a *App) verifySmoke(ctx context.Context, api string) {
	type result struct {
		OK     bool   `json:"ok"`
		AZ     string `json:"az"`
		Checks []struct {
			Name   string  `json:"name"`
			OK     bool    `json:"ok"`
			Ms     float64 `json:"ms"`
			Detail string  `json:"detail"`
		} `json:"checks"`
	}
	azs := map[string]bool{}
	var last result
	// several calls land on different tasks, which shows the AZ spread
	for i := 0; i < 6; i++ {
		body, err := getBody(ctx, api+"/smoke")
		if err != nil || json.Unmarshal(body, &last) != nil {
			a.ui.Err("smoke check: %v", err)
			return
		}
		azs[last.AZ] = true
	}
	for _, c := range last.Checks {
		if c.OK {
			a.ui.OK("task → %-26s %6.1f ms  %s", c.Name, c.Ms, sDim.Render(c.Detail))
		} else {
			a.ui.Err("task → %-26s %s", c.Name, c.Detail)
		}
	}
	list := make([]string, 0, len(azs))
	for az := range azs {
		list = append(list, az)
	}
	a.ui.OK("answers came from %s", strings.Join(list, ", "))
}

// verifyAPI lists open slots through the ALB: the real booking service answers with a
// JSON list (the demo data seeds clinic-1 with covid-vaccine slots).
func (a *App) verifyAPI(ctx context.Context, api string) {
	url := api + "/clinics/clinic-1/slots?type=covid-vaccine"
	body, err := getBody(ctx, url)
	var slots []json.RawMessage
	if err != nil || json.Unmarshal(body, &slots) != nil {
		a.ui.Err("GET /clinics/clinic-1/slots?type=covid-vaccine: %v %s", err, strings.TrimSpace(string(body)))
		return
	}
	a.ui.OK("booking API lists %d open covid-vaccine slots at clinic-1", len(slots))
	if len(slots) == 0 {
		a.offerSeed(ctx)
	}
}

// offerSeed: a fresh deploy has an empty table. Seed it now with the last (or the
// demo) size, if a person says so; --yes and plain runs only say how.
func (a *App) offerSeed(ctx context.Context) {
	a.ui.Warn("the slot table is empty: nothing can be booked until it is seeded")
	if a.opts.yes || !a.ui.TTY() {
		a.ui.Info("seed it with: ./setup.sh seed --clinics 3 --slots-per-type 8")
		return
	}
	size := seedSize{Clinics: 3, Types: defaultTypes, SlotsPerType: 8}
	if last, ok := a.lastSeed(); ok {
		size = last
	}
	outs, err := a.outputs(ctx)
	if err != nil {
		return
	}
	size.Table = str(outs, "table_name")
	if a.ui.Confirm(fmt.Sprintf("Seed %s now with %s? (./setup.sh seed for another size)", size.Table, size)) != nil {
		a.ui.Info("not seeded; later: ./setup.sh seed")
		return
	}
	if err := a.runSeed(ctx, size); err != nil {
		a.ui.Err("seed failed: %v", err)
	}
}

func (a *App) verifyGrafana(ctx context.Context, graf, pw string) {
	live := a.ui.Live("Grafana")
	if err := waitHTTP(ctx, graf+"/api/health", 2*time.Minute, func(n int) { live.Set("waiting (try %d)", n) }); err != nil {
		live.Stop(false, "no answer")
		return
	}
	live.Stop(true, "up")

	body, err := getBodyAuth(ctx, graf+"/api/search?query=Clinic", "admin", pw)
	if err == nil && strings.Contains(string(body), `"clinic-booking"`) {
		a.ui.OK("dashboard \"Clinic booking\" is loaded")
	} else {
		a.ui.Warn("dashboard not found yet")
	}
	body, err = getBodyAuth(ctx, graf+"/api/datasources/uid/cloudwatch/health", "admin", pw)
	if err == nil && strings.Contains(string(body), `"OK"`) {
		a.ui.OK("Grafana can read CloudWatch with LabRole")
	} else {
		a.ui.Warn("Grafana's CloudWatch data source isn't working: %s", strings.TrimSpace(string(body)))
	}
}

// summary is the "where is everything" block at the end of a deploy.
func (a *App) summary(ctx context.Context, outs map[string]tfOutput) {
	rows := [][2]string{
		{"booking API", str(outs, "alb_url")},
	}
	if a.useSmoke() {
		rows = append(rows, [2]string{"smoke test", str(outs, "alb_url") + "/smoke"})
	}
	rows = append(rows,
		[2]string{"Grafana, Prometheus", monitoringWhere(outs)},
		[2]string{"CloudWatch", str(outs, "dashboard_url")},
		[2]string{"cost", a.costLine(ctx, outs)},
	)
	rows = append(rows, [2]string{"end of session", "./setup.sh destroy (the NAT, Redis and ALB bill by the hour)"})
	a.ui.Box("Ready", rows)
}

// ---- small HTTP helpers

func waitHTTP(ctx context.Context, url string, timeout time.Duration, onRetry func(int)) error {
	deadline := time.Now().Add(timeout)
	for n := 1; ; n++ {
		if _, err := getBody(ctx, url); err == nil {
			return nil
		} else if time.Now().After(deadline) {
			return err
		}
		onRetry(n)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
}

func getBody(ctx context.Context, url string) ([]byte, error) { return getBodyAuth(ctx, url, "", "") }

// getBodyAuth GETs url; a non-2xx answer is an error (except /smoke, whose 503 body is the report).
func getBodyAuth(ctx context.Context, url, user, pass string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 && !(strings.HasSuffix(url, "/smoke") && resp.StatusCode == http.StatusServiceUnavailable) {
		return body, fmt.Errorf("%s: HTTP %d", url, resp.StatusCode)
	}
	return body, nil
}

func promTargets(ctx context.Context, prom string) (up, total int) {
	body, err := getBody(ctx, prom+"/api/v1/targets?state=active")
	if err != nil {
		return 0, 0
	}
	var doc struct {
		Data struct {
			ActiveTargets []struct {
				Labels map[string]string `json:"labels"`
				Health string            `json:"health"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return 0, 0
	}
	for _, t := range doc.Data.ActiveTargets {
		if t.Labels["job"] == "booking" {
			total++
			if t.Health == "up" {
				up++
			}
		}
	}
	return up, total
}

// ---- preflight

func (a *App) preflight(ctx context.Context) error {
	var missing []string
	for _, tool := range []string{"terraform", "aws", "docker", "git"} {
		if _, err := exec.LookPath(tool); err != nil {
			missing = append(missing, tool)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing tools: %s (see infra/README.md)", strings.Join(missing, ", "))
	}
	tfv, _ := a.run.Output(ctx, "", "terraform", "version", "-json")
	var v struct {
		Version string `json:"terraform_version"`
	}
	_ = json.Unmarshal([]byte(tfv), &v)
	if _, err := a.run.Output(ctx, "", "docker", "info", "--format", "{{.ServerVersion}}"); err != nil {
		return errors.New("docker is installed but not running; start Docker and try again")
	}
	a.ui.OK("terraform %s, aws, docker, git", v.Version)
	if _, err := os.Stat(a.path(".git")); err != nil {
		a.ui.Warn("not a git checkout: image tags won't name a commit")
	}
	return nil
}
