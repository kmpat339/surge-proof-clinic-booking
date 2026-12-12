package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/charmbracelet/huh"
)

// status shows credentials, what is running, where everything is and what it costs.
func (a *App) status(ctx context.Context) error {
	ui := a.ui
	ui.Header("Status")

	if id, err := a.identity(ctx); err == nil {
		ui.OK("AWS credentials: %s", id.who())
	} else {
		ui.Err("AWS credentials %s: ./setup.sh creds", credsProblem(err))
		return nil
	}

	outs, err := a.outputs(ctx)
	if err != nil || str(outs, "cluster_name") == "" || !a.stackRunning(ctx, outs) {
		ui.Info("Nothing is deployed. ./setup.sh deploy creates the stack (~10 min).")
		a.statusSettings()
		return nil
	}

	// services
	cluster, booking, mon := str(outs, "cluster_name"), str(outs, "service_name"), str(outs, "monitoring_service_name")
	services := []string{booking, mon}
	if adm := str(outs, "admitter_service_name"); adm != "" {
		services = append(services, adm)
	}
	svcs, err := a.describeServices(ctx, cluster, services...)
	if err != nil {
		return err
	}
	ui.Header("Services (ECS Fargate, cluster " + cluster + ")")
	rows := [][]string{{"service", "tasks", "version", "rollout"}}
	for _, name := range services {
		s, ok := svcs[name]
		if !ok {
			rows = append(rows, []string{name, sErr.Render("missing"), "", ""})
			continue
		}
		state, done, failed := rolloutState(s)
		roll := sOK.Render("steady")
		if failed {
			roll = sErr.Render("rolled back")
		} else if !done {
			roll = sWarn.Render(state)
		}
		tags := a.containerTags(ctx, s.TaskDef)
		version := tags["booking"]
		if name == mon {
			version = fmt.Sprintf("prometheus %s, grafana %s, discovery %s", short(tags["prometheus"]), short(tags["grafana"]), short(tags["discovery"]))
		}
		if strings.HasSuffix(name, "-admitter") {
			version = tags["admitter"]
			if s.DesiredCount == 0 {
				version = sDim.Render("waiting room off (--set waiting_room_enabled=true)")
			}
		}
		rows = append(rows, []string{
			strings.TrimPrefix(name, a.project+"-"),
			fmt.Sprintf("%d/%d running", s.RunningCount, s.DesiredCount),
			fmt.Sprintf("rev %s · %s", revision(s.TaskDef), version),
			roll,
		})
	}
	ui.Table(rows)

	h, total := a.targetHealth(ctx, str(outs, "target_group_arn"))
	ui.Info("ALB: %d/%d booking targets healthy", h, total)
	if outs["autoscaling_enabled"].Value != nil && string(outs["autoscaling_enabled"].Value) == "true" {
		ui.Info("autoscaling: on (it changes the task count by itself)")
	} else {
		ui.Info("autoscaling: off (task count fixed; change it with ./setup.sh tasks N)")
	}

	// where things are
	ui.Header("Endpoints")
	rows2 := [][2]string{
		{"booking API", str(outs, "alb_url")},
		{"Grafana, Prometheus", monitoringWhere(outs)},
	}
	if a.opts.secrets {
		rows2 = append(rows2, [2]string{"Grafana password", str(outs, "grafana_admin_password")})
	} else {
		rows2 = append(rows2, [2]string{"Grafana password", sDim.Render("hidden: ./setup.sh status --secrets")})
	}
	rows2 = append(rows2,
		[2]string{"CloudWatch", str(outs, "dashboard_url")},
		[2]string{"logs", str(outs, "log_group")},
	)
	if monitoringPublic(outs) {
		rows2 = append(rows2, [2]string{"open to", strings.Join(strList(outs, "operator_cidrs"), ", ")})
	}
	ui.KV(rows2)

	ui.Header("Data")
	var tables map[string]string
	_ = json.Unmarshal(outs["table_names"].Value, &tables)
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t)
	}
	ui.KV([][2]string{
		{"DynamoDB", strings.Join(sortStrings(names), ", ")},
		{"Redis", str(outs, "redis_address")},
		{"waiting room", str(outs, "waiting_room_queue_url")},
		{"last seed", a.seedLine()},
	})

	a.statusSettings()
	ui.Header("Cost")
	ui.Info("%s", a.costLine(ctx, outs))
	ui.Dim("./setup.sh destroy at the end of the session brings it to $0.")
	return nil
}

func (a *App) statusSettings() {
	m, err := a.loadSettings()
	if err != nil {
		a.ui.Err("%v", err)
		return
	}
	a.ui.Header("Settings you changed (" + settingsFile + ")")
	if len(m) == 0 {
		a.ui.Dim("none: every setting is at its default. ./setup.sh settings to change one.")
		return
	}
	var rows [][2]string
	for _, s := range schema {
		if v, ok := m[s.Name]; ok {
			rows = append(rows, [2]string{s.Name, formatValue(v)})
		}
	}
	a.ui.KV(rows)
}

// costLine estimates the hourly cost of what runs now (us-east-1 on-demand prices).
func (a *App) costLine(ctx context.Context, outs map[string]tfOutput) string {
	tasks := 1
	if svcs, err := a.describeServices(ctx, str(outs, "cluster_name"), str(outs, "service_name")); err == nil {
		tasks = max(1, svcs[str(outs, "service_name")].DesiredCount)
	}
	const (
		nat        = 0.045
		alb        = 0.0225
		redis      = 0.017
		publicIPs  = 3 * 0.005 // NAT + 2 ALB addresses
		perTask    = 0.25*0.04048 + 0.5*0.004445
		monitoring = 0.5*0.04048 + 1*0.004445
	)
	hour := nat + alb + redis + publicIPs + monitoring + float64(tasks)*perTask
	return fmt.Sprintf("about $%.2f/hour with %s (≈ $%.2f/day if left up), plus DynamoDB/SQS per request", hour, plural(tasks, "booking task"), hour*24)
}

// ---- credentials and destroy

func (a *App) creds(ctx context.Context) error {
	a.ui.Header("AWS credentials")
	if id, err := a.identity(ctx); err == nil {
		a.ui.OK("current credentials work: %s", id.who())
		if !a.ui.TTY() {
			return nil
		}
		replace := false
		if err := huh.NewForm(huh.NewGroup(huh.NewConfirm().Title("Replace them with a new Learner Lab session?").Value(&replace))).Run(); err != nil || !replace {
			return err
		}
	} else if !a.ui.TTY() {
		return fmt.Errorf("AWS credentials %s; run ./setup.sh creds in a terminal", credsProblem(err))
	}
	if err := a.promptCreds(ctx); err != nil {
		return err
	}
	id, err := a.identity(ctx)
	if err != nil {
		return fmt.Errorf("the new credentials don't work either: %s", credsProblem(err))
	}
	a.ui.OK("working: %s", id.who())
	return nil
}

func (a *App) destroy(ctx context.Context) error {
	ui := a.ui
	ui.Plan([]string{"Preflight", "Terraform init", "Destroy"})
	ui.Header("Destroy")
	ui.Step(1, 3, "Preflight", "tools and AWS credentials")
	if err := a.preflight(ctx); err != nil {
		return err
	}
	if _, err := a.ensureCreds(ctx); err != nil {
		return err
	}
	log, err := a.run.Log("destroy")
	if err != nil {
		return err
	}
	defer log.Close()
	ui.Step(2, 3, "Terraform init", "")
	if err := a.tfInit(ctx, log); err != nil {
		return stepError(log, err)
	}
	ui.OK("ready")
	ui.Step(3, 3, "Destroy", "everything this Terraform created")
	n := a.stateCount(ctx)
	if n == 0 {
		ui.Box("Destroy", [][2]string{{"result", "nothing is deployed, nothing to delete"}})
		return nil
	}
	ui.Info("%s will be deleted: everything this Terraform created (and any data in it).", plural(n, "resource"))
	ui.Warn("Save anything the report needs first (Locust CSVs, faults.csv, screenshots): logs and Prometheus data go too.")
	if err := a.confirm(fmt.Sprintf("Destroy all %d resources?", n)); err != nil {
		return err
	}
	if err := a.tfApply(ctx, log, "terraform destroy", n, ""); err != nil {
		return stepError(log, err)
	}
	ui.Box("Destroyed", [][2]string{{"result", "everything this Terraform created is gone; AWS charges stop now"}})
	return nil
}

// ---- helpers

func short(tag string) string {
	if i := strings.LastIndex(tag, "-"); i >= 0 && len(tag)-i > 6 {
		return tag[:i] // drop the image id, keep the commit
	}
	return tag
}

func strList(outs map[string]tfOutput, key string) []string {
	var l []string
	if o, ok := outs[key]; ok {
		_ = json.Unmarshal(o.Value, &l)
	}
	return l
}

func sortStrings(s []string) []string {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	return s
}

// monitoringWhere says how to open Grafana and Prometheus.
func monitoringWhere(outs map[string]tfOutput) string {
	if monitoringPublic(outs) {
		return str(outs, "grafana_url") + ", " + str(outs, "prometheus_url") + sDim.Render("   (public backup mode, your IP only; user admin)")
	}
	return "private: ./setup.sh grafana opens them on localhost:3000 / :9090" + sDim.Render("   (user admin)")
}

func (a *App) seedLine() string {
	s, ok := a.lastSeed()
	if !ok {
		return sDim.Render("not seeded from this laptop: ./setup.sh seed")
	}
	return fmt.Sprintf("%s (%s)", s, s.SeededUTC)
}
