// Command discovery tells Prometheus which booking tasks to scrape.
//
// Learner Lab blocks Cloud Map, so Prometheus can't find ECS tasks on its own, and
// scraping through the ALB would mix every task into one series. Instead, every
// INTERVAL this sidecar asks the ECS API for the running tasks of each service and
// writes a Prometheus file_sd target list into OUTPUT_DIR (one <job>.json per service).
// Prometheus re-reads the file when it changes, so tasks added by set-tasks.sh or
// autoscaling, and tasks killed by fault-inject.sh, show up within one interval.
//
// Env:
//
//	CLUSTER     ECS cluster name
//	TARGETS     comma-separated job=service:port, e.g. "booking=clinic-booking:8080"
//	OUTPUT_DIR  directory shared with Prometheus (default /sd)
//	INTERVAL    poll interval (default 10s)
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
)

// target is one ECS service to discover.
type target struct {
	job     string // Prometheus job name, e.g. "booking"
	service string // ECS service name
	port    int    // port /metrics is served on
}

// group is one entry of a Prometheus file_sd file.
type group struct {
	Targets []string          `json:"targets"`
	Labels  map[string]string `json:"labels"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cluster := os.Getenv("CLUSTER")
	targets, err := parseTargets(os.Getenv("TARGETS"))
	if cluster == "" || err != nil {
		logger.Error("bad config: need CLUSTER and TARGETS=job=service:port,...", "err", err)
		os.Exit(1)
	}
	outDir := envOr("OUTPUT_DIR", "/sd")
	interval, err := time.ParseDuration(envOr("INTERVAL", "10s"))
	if err != nil {
		logger.Error("bad INTERVAL", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		logger.Error("load aws config", "err", err)
		os.Exit(1)
	}
	client := ecs.NewFromConfig(cfg)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		for _, t := range targets {
			// A failed poll keeps the previous file, so Prometheus keeps scraping the
			// last known tasks instead of dropping them all
			groups, err := discover(ctx, client, cluster, t)
			if err != nil {
				logger.Error("discover", "job", t.job, "err", err)
				continue
			}
			changed, err := writeAtomic(filepath.Join(outDir, t.job+".json"), groups)
			if err != nil {
				logger.Error("write", "job", t.job, "err", err)
				continue
			}
			if changed {
				logger.Info("targets changed", "job", t.job, "count", len(groups))
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// discover returns one file_sd group per running task of the service, labelled with
// the task id, AZ and task-definition revision (the revision shows old vs new code
// during a rolling update).
func discover(ctx context.Context, client *ecs.Client, cluster string, t target) ([]group, error) {
	var arns []string
	pages := ecs.NewListTasksPaginator(client, &ecs.ListTasksInput{
		Cluster:       aws.String(cluster),
		ServiceName:   aws.String(t.service),
		DesiredStatus: ecstypes.DesiredStatusRunning,
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		arns = append(arns, page.TaskArns...)
	}

	groups := []group{}
	// DescribeTasks takes at most 100 tasks per call
	for start := 0; start < len(arns); start += 100 {
		end := min(start+100, len(arns))
		out, err := client.DescribeTasks(ctx, &ecs.DescribeTasksInput{Cluster: aws.String(cluster), Tasks: arns[start:end]})
		if err != nil {
			return nil, err
		}
		for _, task := range out.Tasks {
			// Only tasks that are actually up; a PROVISIONING task has no IP yet
			if aws.ToString(task.LastStatus) != "RUNNING" {
				continue
			}
			ip := privateIP(task)
			if ip == "" {
				continue
			}
			taskARN := aws.ToString(task.TaskArn)
			taskDef := aws.ToString(task.TaskDefinitionArn)
			groups = append(groups, group{
				Targets: []string{fmt.Sprintf("%s:%d", ip, t.port)},
				Labels: map[string]string{
					"task":     taskARN[strings.LastIndex(taskARN, "/")+1:],
					"az":       aws.ToString(task.AvailabilityZone),
					"revision": taskDef[strings.LastIndex(taskDef, ":")+1:],
				},
			})
		}
	}

	// Stable order, so an unchanged task set writes an identical file
	sort.Slice(groups, func(i, j int) bool { return groups[i].Targets[0] < groups[j].Targets[0] })
	return groups, nil
}

// privateIP reads the task's ENI address (awsvpc network mode).
func privateIP(task ecstypes.Task) string {
	for _, att := range task.Attachments {
		for _, d := range att.Details {
			if aws.ToString(d.Name) == "privateIPv4Address" {
				return aws.ToString(d.Value)
			}
		}
	}
	return ""
}

// writeAtomic writes the file only if its content changed, via a temp file and rename,
// so Prometheus never reads a half-written file. Returns whether it changed.
func writeAtomic(path string, groups []group) (bool, error) {
	data, err := json.MarshalIndent(groups, "", "  ")
	if err != nil {
		return false, err
	}
	if old, err := os.ReadFile(path); err == nil && string(old) == string(data) {
		return false, nil
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return false, err
	}
	return true, os.Rename(tmp, path)
}

// parseTargets reads "booking=clinic-booking:8080,raft=...:9000".
func parseTargets(s string) ([]target, error) {
	var out []target
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		job, rest, ok1 := strings.Cut(item, "=")
		service, portStr, ok2 := strings.Cut(rest, ":")
		port, err := strconv.Atoi(portStr)
		if !ok1 || !ok2 || err != nil || job == "" || service == "" {
			return nil, fmt.Errorf("bad target %q, want job=service:port", item)
		}
		out = append(out, target{job: job, service: service, port: port})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no targets")
	}
	return out, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
