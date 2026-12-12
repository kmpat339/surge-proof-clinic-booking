package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// image is one container image the stack runs.
type image struct {
	name       string // ECR repo suffix and the <name>_image_tag variable
	context    string // docker build context
	dockerfile string
	prefix     string // tag prefix ("smoke-" while the smoke server stands in)
	service    string // "booking" or "monitoring"
	container  string // container name in that service's task definition
}

func (a *App) images(smoke bool) []image {
	booking := image{name: "booking", context: a.root, dockerfile: a.path("Dockerfile"), service: "booking", container: "booking"}
	if smoke {
		booking.context, booking.dockerfile, booking.prefix = a.path("infra", "smoke"), a.path("infra", "smoke", "Dockerfile"), "smoke-"
	}
	mon := func(n string) image {
		return image{name: n, context: a.path("infra", "monitoring", n), dockerfile: a.path("infra", "monitoring", n, "Dockerfile"), service: "monitoring", container: n}
	}
	imgs := []image{booking, mon("prometheus"), mon("grafana"), mon("discovery")}
	// E4's admission worker (Milena's src/admitter), once it is in the checkout
	if a.hasAdmitter() {
		imgs = append(imgs, image{name: "admitter", context: a.root, dockerfile: a.path("infra", "admitter", "Dockerfile"),
			service: "admitter", container: "admitter"})
	}
	return imgs
}

// hasAdmitter: the waiting room's admission worker code is in this checkout.
func (a *App) hasAdmitter() bool {
	_, err := os.Stat(a.path("src", "admitter"))
	return err == nil
}

// useSmoke: the smoke-test server stands in until the booking service's Dockerfile is at
// the repo root (or when asked with --smoke).
func (a *App) useSmoke() bool {
	if a.opts.smoke {
		return true
	}
	_, err := os.Stat(a.path("Dockerfile"))
	return err != nil
}

// buildImages builds every image and pushes only those whose code changed since the
// version that is running. An unchanged image keeps its running tag, so Terraform sees
// no change and that service's tasks are left alone. Returns name -> tag and whether
// the booking image changed.
func (a *App) buildImages(ctx context.Context, log io.Writer, registry string, running map[string]string) (map[string]string, bool, error) {
	commit, _ := a.run.Output(ctx, "", "git", "rev-parse", "--short", "HEAD")
	commit = strings.TrimSpace(commit)
	if commit == "" {
		commit = "nogit"
	}
	if st, _ := a.run.Output(ctx, "", "git", "status", "--porcelain"); strings.TrimSpace(st) != "" {
		commit += "-dirty"
	}

	tags := map[string]string{}
	bookingChanged := false
	iid := a.path(".clinic", "iid")
	for _, img := range a.images(a.useSmoke()) {
		live := a.ui.Live("image " + img.name)
		live.Set("building")
		// linux/amd64: Fargate runs x86_64, even when built on an Apple Silicon laptop.
		// --provenance=false: no build-time attestation, so the same code always gives the
		// same image id (and ECR gets one plain image, not an index)
		if err := a.run.Run(ctx, log, "", nil, "docker", "build", "--platform", "linux/amd64", "--provenance=false",
			"--iidfile", iid, "-f", img.dockerfile, img.context); err != nil {
			live.Stop(false, "build failed")
			return nil, false, err
		}
		raw, err := os.ReadFile(iid)
		if err != nil {
			live.Stop(false, "build failed")
			return nil, false, err
		}
		id := strings.TrimPrefix(strings.TrimSpace(string(raw)), "sha256:")[:12]
		tag := img.prefix + commit + "-" + id

		if cur := running[img.name]; cur != "" && cur[strings.LastIndex(cur, "-")+1:] == id {
			tags[img.name] = cur
			live.Stop(true, "unchanged (%s)", cur)
			continue
		}
		live.Set("pushing")
		repo := registry + "/" + a.project + "-" + img.name
		if err := a.run.Run(ctx, log, "", nil, "docker", "tag", "sha256:"+id0(raw), repo+":"+tag); err != nil {
			live.Stop(false, "tag failed")
			return nil, false, err
		}
		if err := a.run.Run(ctx, log, "", nil, "docker", "push", repo+":"+tag); err != nil {
			live.Stop(false, "push failed")
			return nil, false, err
		}
		tags[img.name] = tag
		if img.name == "booking" {
			bookingChanged = true
		}
		live.Stop(true, "pushed %s", tag)
	}
	return tags, bookingChanged, nil
}

// id0 is the full image id from an --iidfile.
func id0(raw []byte) string {
	return strings.TrimPrefix(strings.TrimSpace(string(raw)), "sha256:")
}

// saveImageTags writes infra/terraform/images.auto.tfvars.json so later applies keep these tags.
func (a *App) saveImageTags(tags map[string]string) error {
	m := map[string]string{}
	for name, tag := range tags {
		m[name+"_image_tag"] = tag
	}
	data, _ := json.MarshalIndent(m, "", "  ")
	// the bash deploy.sh used image.auto.tfvars; two files setting the same variable would be confusing
	_ = os.Remove(filepath.Join(a.tfDir, "image.auto.tfvars"))
	return os.WriteFile(filepath.Join(a.tfDir, "images.auto.tfvars.json"), append(data, '\n'), 0o644)
}

func (a *App) ecrLogin(ctx context.Context, log io.Writer, registry string) error {
	pw, err := a.run.Output(ctx, "", "aws", "ecr", "get-login-password", "--region", a.region)
	if err != nil {
		return err
	}
	return a.run.Run(ctx, log, "", strings.NewReader(pw), "docker", "login", "--username", "AWS", "--password-stdin", registry)
}

// ---- what is running

type deployment struct {
	Status         string `json:"status"` // PRIMARY (newest) or ACTIVE (older, being replaced)
	RolloutState   string `json:"rolloutState"`
	RunningCount   int    `json:"runningCount"`
	DesiredCount   int    `json:"desiredCount"`
	TaskDefinition string `json:"taskDefinition"`
}

type service struct {
	Name         string       `json:"serviceName"`
	Status       string       `json:"status"`
	RunningCount int          `json:"runningCount"`
	DesiredCount int          `json:"desiredCount"`
	PendingCount int          `json:"pendingCount"`
	TaskDef      string       `json:"taskDefinition"`
	Deployments  []deployment `json:"deployments"`
}

func (a *App) describeServices(ctx context.Context, cluster string, names ...string) (map[string]service, error) {
	args := append([]string{"ecs", "describe-services", "--cluster", cluster, "--output", "json", "--services"}, names...)
	out, err := a.run.Output(ctx, "", "aws", args...)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Services []service `json:"services"`
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		return nil, err
	}
	m := map[string]service{}
	for _, s := range doc.Services {
		if s.Status == "ACTIVE" {
			m[s.Name] = s
		}
	}
	return m, nil
}

// containerTags reads image tags per container from a task definition.
func (a *App) containerTags(ctx context.Context, taskDef string) map[string]string {
	out, err := a.run.Output(ctx, "", "aws", "ecs", "describe-task-definition", "--task-definition", taskDef, "--output", "json")
	if err != nil {
		return nil
	}
	var doc struct {
		TaskDefinition struct {
			ContainerDefinitions []struct {
				Name  string `json:"name"`
				Image string `json:"image"`
			} `json:"containerDefinitions"`
		} `json:"taskDefinition"`
	}
	if json.Unmarshal([]byte(out), &doc) != nil {
		return nil
	}
	m := map[string]string{}
	for _, c := range doc.TaskDefinition.ContainerDefinitions {
		m[c.Name] = c.Image[strings.LastIndex(c.Image, ":")+1:]
	}
	return m
}

// runningTags is image name -> tag for everything running now (empty on a fresh stack).
func (a *App) runningTags(ctx context.Context, outs map[string]tfOutput) map[string]string {
	cluster, booking, mon, adm := str(outs, "cluster_name"), str(outs, "service_name"), str(outs, "monitoring_service_name"), str(outs, "admitter_service_name")
	tags := map[string]string{}
	if cluster == "" || booking == "" {
		return tags
	}
	names := []string{booking}
	for _, n := range []string{mon, adm} {
		if n != "" {
			names = append(names, n)
		}
	}
	svcs, err := a.describeServices(ctx, cluster, names...)
	if err != nil {
		return tags
	}
	if s, ok := svcs[booking]; ok {
		if t := a.containerTags(ctx, s.TaskDef)["booking"]; t != "" {
			tags["booking"] = t
		}
	}
	if s, ok := svcs[mon]; ok {
		for name, t := range a.containerTags(ctx, s.TaskDef) {
			tags[name] = t
		}
	}
	if s, ok := svcs[adm]; ok {
		if t := a.containerTags(ctx, s.TaskDef)["admitter"]; t != "" && t != "none" {
			tags["admitter"] = t
		}
	}
	return tags
}

func revision(taskDefArn string) string {
	return taskDefArn[strings.LastIndex(taskDefArn, ":")+1:]
}

func plural(n int, word string) string {
	if n == 1 {
		return fmt.Sprintf("%d %s", n, word)
	}
	return fmt.Sprintf("%d %ss", n, word)
}
