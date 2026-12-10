package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// What each module is for, shown next to the plan so people see what is being built.
var moduleInfo = map[string]string{
	"network":         "VPC, subnets in 2 AZs, NAT gateway, DynamoDB/S3 endpoints, security groups",
	"ecr":             "image repositories",
	"booking_service": "ECS cluster, booking service on Fargate, ALB, autoscaling",
	"data":            "DynamoDB tables (slot store)",
	"cache":           "ElastiCache Redis (slot-list cache)",
	"waiting_room":    "SQS queue + dead-letter queue",
	"monitoring":      "Prometheus + Grafana on Fargate, ALB listeners :3000/:9090",
	"dashboard":       "CloudWatch dashboard",
	"(root)":          "shared lookups",
}

// ---- plan

type resourceChange struct {
	Address       string `json:"address"`
	ModuleAddress string `json:"module_address"`
	Type          string `json:"type"`
	Change        struct {
		Actions []string `json:"actions"`
	} `json:"change"`
}

type planSummary struct {
	Changes                         []resourceChange
	Create, Update, Replace, Delete int
}

// parsePlan reads `terraform show -json <plan>` and keeps the resources that change.
func parsePlan(data []byte) (planSummary, error) {
	var doc struct {
		ResourceChanges []resourceChange `json:"resource_changes"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return planSummary{}, err
	}
	var ps planSummary
	for _, rc := range doc.ResourceChanges {
		switch action(rc.Change.Actions) {
		case "create":
			ps.Create++
		case "update":
			ps.Update++
		case "replace":
			ps.Replace++
		case "delete":
			ps.Delete++
		default:
			continue // no-op, read
		}
		ps.Changes = append(ps.Changes, rc)
	}
	return ps, nil
}

func (ps planSummary) total() int { return ps.Create + ps.Update + ps.Replace + ps.Delete }

func action(actions []string) string {
	switch strings.Join(actions, ",") {
	case "create":
		return "create"
	case "update":
		return "update"
	case "delete,create", "create,delete":
		return "replace"
	case "delete":
		return "delete"
	}
	return "no-op"
}

// moduleOf turns "module.network.aws_subnet.public[0]" into "network".
func moduleOf(rc resourceChange) string {
	m := rc.ModuleAddress
	if m == "" {
		return "(root)"
	}
	m = strings.TrimPrefix(m, "module.")
	if i := strings.Index(m, "."); i >= 0 {
		m = m[:i]
	}
	if i := strings.Index(m, "["); i >= 0 {
		m = m[:i]
	}
	return m
}

// showPlan prints a per-module table of what will change, and every update, replace and
// delete by name (those are the ones that touch something already running).
func (a *App) showPlan(ps planSummary) {
	type counts struct{ c, u, r, d int }
	per := map[string]*counts{}
	for _, rc := range ps.Changes {
		m := moduleOf(rc)
		if per[m] == nil {
			per[m] = &counts{}
		}
		switch action(rc.Change.Actions) {
		case "create":
			per[m].c++
		case "update":
			per[m].u++
		case "replace":
			per[m].r++
		case "delete":
			per[m].d++
		}
	}
	mods := make([]string, 0, len(per))
	for m := range per {
		mods = append(mods, m)
	}
	sort.Strings(mods)

	n := func(v int, style func(...string) string) string {
		if v == 0 {
			return sDim.Render("·")
		}
		return style(fmt.Sprint(v))
	}
	rows := [][]string{{"module", "create", "update", "replace", "delete", "what it is"}}
	for _, m := range mods {
		c := per[m]
		rows = append(rows, []string{m, n(c.c, sOK.Render), n(c.u, sWarn.Render), n(c.r, sWarn.Render), n(c.d, sErr.Render), sDim.Render(moduleInfo[m])})
	}
	a.ui.Table(rows)

	for _, rc := range ps.Changes {
		switch act := action(rc.Change.Actions); act {
		case "update":
			a.ui.Info("%s %s", sWarn.Render("~ update "), rc.Address)
		case "replace":
			a.ui.Info("%s %s", sWarn.Render("± replace"), rc.Address)
		case "delete":
			a.ui.Info("%s %s", sErr.Render("- delete "), rc.Address)
		}
	}
	a.ui.Info("%s to create, %s to update, %s to replace, %s to delete",
		sBold.Render(fmt.Sprint(ps.Create)), sBold.Render(fmt.Sprint(ps.Update)),
		sBold.Render(fmt.Sprint(ps.Replace)), sBold.Render(fmt.Sprint(ps.Delete)))
}

// tfPlan writes a plan to .clinic/plan.tfplan and summarises it. It reports false when
// nothing would change.
func (a *App) tfPlan(ctx context.Context, log io.Writer, label string, args ...string) (planSummary, bool, error) {
	planFile := a.path(".clinic", "plan.tfplan")
	live := a.ui.Live(label)
	refreshed := 0
	cmdArgs := append([]string{"-chdir=" + a.tfDir, "plan", "-input=false", "-json", "-detailed-exitcode", "-out=" + planFile}, args...)
	err := a.run.Stream(ctx, log, "", func(line string) {
		var ev tfEvent
		if json.Unmarshal([]byte(line), &ev) != nil {
			return
		}
		a.tfMessage(ev)
		switch ev.Type {
		case "refresh_complete":
			refreshed++
			live.Set("checked %d existing resources", refreshed)
		case "planned_change":
			live.Set("working out changes")
		case "diagnostic":
			if ev.Diagnostic.Severity == "error" {
				live.Line(sErr.Render("error: ") + ev.Diagnostic.Summary + " " + ev.Diagnostic.Detail)
			}
		}
	}, "terraform", cmdArgs...)
	// -detailed-exitcode: 0 = no changes (err is nil), 2 = changes, anything else = failed
	switch {
	case err == nil:
		live.Stop(true, "no changes")
		return planSummary{}, false, nil
	case exitCode(err) == 2:
	default:
		live.Stop(false, "plan failed")
		return planSummary{}, false, err
	}
	out, err := a.run.Output(ctx, "", "terraform", "-chdir="+a.tfDir, "show", "-json", planFile)
	if err != nil {
		live.Stop(false, "couldn't read the plan")
		return planSummary{}, false, err
	}
	ps, err := parsePlan([]byte(out))
	if err != nil {
		live.Stop(false, "couldn't read the plan")
		return planSummary{}, false, err
	}
	live.Stop(true, "%d changes", ps.total())
	return ps, true, nil
}

// ---- apply

// tfEvent is one line of terraform's -json output (the fields we use).
type tfEvent struct {
	Type    string `json:"type"`
	Message string `json:"@message"`
	Hook    struct {
		Resource struct {
			Addr string `json:"addr"`
		} `json:"resource"`
		Action  string  `json:"action"`
		Elapsed float64 `json:"elapsed_seconds"`
	} `json:"hook"`
	Changes struct {
		Add, Change, Remove int
	} `json:"changes"`
	Diagnostic struct {
		Severity string `json:"severity"`
		Summary  string `json:"summary"`
		Detail   string `json:"detail"`
		Address  string `json:"address"`
	} `json:"diagnostic"`
}

var verbs = map[string]string{"create": "creating", "update": "updating", "replace": "replacing", "delete": "deleting", "read": "reading"}

// tfApply applies a saved plan (or runs `destroy` when planFile is empty), showing
// "done/total" and the resource that has been working longest. Slow resources (NAT,
// Redis, ALB) get their own line when they finish.
func (a *App) tfApply(ctx context.Context, log io.Writer, label string, total int, planFile string) error {
	live := a.ui.Live(label)
	started := map[string]time.Time{}
	done, failed := 0, 0
	var errs []string

	args := []string{"-chdir=" + a.tfDir, "apply", "-input=false", "-json", planFile}
	if planFile == "" {
		args = []string{"-chdir=" + a.tfDir, "destroy", "-input=false", "-json", "-auto-approve"}
	}
	err := a.run.Stream(ctx, log, "", func(line string) {
		var ev tfEvent
		if json.Unmarshal([]byte(line), &ev) != nil {
			return
		}
		a.tfMessage(ev)
		addr := ev.Hook.Resource.Addr
		switch ev.Type {
		case "apply_start":
			started[addr] = time.Now()
		case "apply_complete":
			delete(started, addr)
			if ev.Hook.Action == "read" {
				return // a data-source lookup, not one of the resources being changed
			}
			done++
			if ev.Hook.Elapsed >= 30 {
				live.Line(sDim.Render(fmt.Sprintf("%-9s %s  %s", ev.Hook.Action, shortAddr(addr), elapsed(time.Duration(ev.Hook.Elapsed)*time.Second))))
			}
		case "apply_errored":
			failed++
			delete(started, addr)
		case "diagnostic":
			if ev.Diagnostic.Severity == "error" {
				errs = append(errs, strings.TrimSpace(ev.Diagnostic.Address+": "+ev.Diagnostic.Summary+"\n"+ev.Diagnostic.Detail))
			}
		}
		// show the resource that has been running longest
		var slowest string
		var since time.Time
		for r, t := range started {
			if slowest == "" || t.Before(since) {
				slowest, since = r, t
			}
		}
		status := fmt.Sprintf("%d/%d done", done, total)
		if slowest != "" {
			status += fmt.Sprintf(" · %s (%s)", shortAddr(slowest), elapsed(time.Since(since)))
		}
		live.Set("%s", status)
	}, "terraform", args...)

	if err != nil || failed > 0 {
		live.Stop(false, "%d done, %d failed", done, failed)
		for _, e := range errs {
			a.ui.Err("%s", strings.ReplaceAll(e, "\n", "\n      "))
		}
		if err == nil {
			err = fmt.Errorf("%d resources failed", failed)
		}
		return err
	}
	live.Stop(true, "%d resources", done)
	return nil
}

// tfMessage copies terraform's own human-readable line (e.g. "module.cache...: Creating...")
// into the log pane; progress ticks and the version banner are left out.
func (a *App) tfMessage(ev tfEvent) {
	switch ev.Type {
	case "apply_progress", "version", "":
		return
	}
	if ev.Message != "" {
		fmt.Fprintln(a.ui.Log(), ev.Message)
	}
}

// shortAddr drops the "module." noise: module.cache.aws_elasticache_cluster.this -> cache/aws_elasticache_cluster.this
func shortAddr(addr string) string {
	if strings.HasPrefix(addr, "module.") {
		rest := strings.TrimPrefix(addr, "module.")
		if i := strings.Index(rest, "."); i >= 0 {
			return rest[:i] + "/" + rest[i+1:]
		}
	}
	return addr
}

// ---- outputs and state

type tfOutput struct {
	Value     json.RawMessage `json:"value"`
	Sensitive bool            `json:"sensitive"`
}

func (a *App) outputs(ctx context.Context) (map[string]tfOutput, error) {
	out, err := a.run.Output(ctx, "", "terraform", "-chdir="+a.tfDir, "output", "-json")
	if err != nil {
		return nil, err
	}
	m := map[string]tfOutput{}
	return m, json.Unmarshal([]byte(out), &m)
}

// str reads a string output ("" when missing).
func str(outs map[string]tfOutput, key string) string {
	var s string
	if o, ok := outs[key]; ok {
		_ = json.Unmarshal(o.Value, &s)
	}
	return s
}

// stateCount is how many resources Terraform manages right now.
func (a *App) stateCount(ctx context.Context) int {
	out, err := a.run.Output(ctx, "", "terraform", "-chdir="+a.tfDir, "state", "list")
	if err != nil {
		return 0
	}
	n := 0
	for _, l := range strings.Split(out, "\n") {
		if l = strings.TrimSpace(l); l != "" && !isDataSource(l) {
			n++
		}
	}
	return n
}

// isDataSource: "data.aws_iam_role.x" or "module.m.data.aws_x.y" is a lookup, not a resource.
// (module.data.aws_dynamodb_table.this is a resource in the module named "data".)
func isDataSource(addr string) bool {
	for strings.HasPrefix(addr, "module.") {
		rest := strings.TrimPrefix(addr, "module.")
		i := strings.Index(rest, ".")
		if i < 0 {
			return false
		}
		addr = rest[i+1:]
	}
	return strings.HasPrefix(addr, "data.")
}

func (a *App) inState(ctx context.Context, addr string) bool {
	out, err := a.run.Output(ctx, "", "terraform", "-chdir="+a.tfDir, "state", "list")
	if err != nil {
		return false
	}
	for _, l := range strings.Split(out, "\n") {
		if strings.TrimSpace(l) == addr {
			return true
		}
	}
	return false
}

// tfInit is quick when nothing changed (providers and modules are cached in infra/terraform/.terraform).
func (a *App) tfInit(ctx context.Context, log io.Writer) error {
	return a.run.Run(ctx, log, "", nil, "terraform", "-chdir="+a.tfDir, "init", "-input=false", "-no-color")
}
