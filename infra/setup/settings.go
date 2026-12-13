package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/charmbracelet/huh"
)

// Settings are the Terraform variables people change, kept in one JSON file that
// Terraform loads by itself: infra/terraform/clinic.auto.tfvars.json (gitignored). Anything
// not in the file uses the default from infra/terraform/variables.tf.

const settingsFile = "infra/terraform/clinic.auto.tfvars.json"

type setting struct {
	Name    string
	Kind    string // number, bool, string, list, map
	Help    string
	Default string
	Choices []string
}

var schema = []setting{
	{Name: "desired_count", Kind: "number", Default: "1", Help: "Booking tasks; every deploy applies it while autoscaling is off (./setup.sh tasks N sets it too)"},
	{Name: "hold_mode", Kind: "string", Default: "conditional", Choices: []string{"conditional", "naive", "lock"}, Help: "How a hold is written (E2): conditional = DynamoDB conditional write"},
	{Name: "autoscaling_enabled", Kind: "bool", Default: "false", Help: "Target-tracking autoscaling. Off for E1/E2/E5, on for E4"},
	{Name: "autoscaling_metric", Kind: "string", Default: "cpu", Choices: []string{"cpu", "requests"}, Help: "cpu = average CPU %, requests = ALB requests per task per minute"},
	{Name: "autoscaling_target", Kind: "number", Default: "70", Help: "70 for cpu (%); e.g. 30000 for requests"},
	{Name: "autoscaling_min", Kind: "number", Default: "1", Help: "Fewest tasks autoscaling keeps"},
	{Name: "autoscaling_max", Kind: "number", Default: "8", Help: "Most tasks autoscaling adds"},
	{Name: "health_check_interval", Kind: "number", Default: "30", Help: "ALB health check every N seconds (E5: 30 vs 10)"},
	{Name: "health_check_unhealthy_threshold", Kind: "number", Default: "2", Help: "Failed checks before the ALB stops routing to a task"},
	{Name: "deregistration_delay", Kind: "number", Default: "30", Help: "Seconds the ALB drains a task being removed"},
	{Name: "booking_stop_timeout", Kind: "number", Default: "30", Help: "SIGTERM -> SIGKILL seconds when a task stops (2 = crash-like, E5)"},
	{Name: "store_backend", Kind: "string", Default: "dynamodb", Choices: []string{"dynamodb", "raft"}, Help: "Slot store the service uses (raft: E6)"},
	{Name: "waiting_room_enabled", Kind: "bool", Default: "false", Help: "E4: run the admission worker (1 task) and require admission for holds"},
	{Name: "admit_rate", Kind: "number", Default: "the worker's default", Help: "E4: patients the waiting room admits per second (ADMIT_RATE)"},
	{Name: "admit_window_ms", Kind: "number", Default: "the worker's default", Help: "E4: opening window in ms, admitted in random order (ADMIT_WINDOW_MS)"},
	{Name: "cache_ttl_ms", Kind: "number", Default: "the service's default", Help: "E3: slot-list cache lifetime in ms, passed as CACHE_TTL_MS (0 = no cache)"},
	{Name: "extra_env", Kind: "map", Default: "none", Help: "Extra env vars for the booking service, KEY=VALUE,KEY2=VALUE (e.g. HOLD_MODE=naive for E2)"},
	{Name: "monitoring_public", Kind: "bool", Default: "false", Help: "Backup only: put Grafana/Prometheus behind the ALB if the private port-forward is blocked"},
	{Name: "operator_cidrs", Kind: "list", Default: "your current IP", Help: "With monitoring_public: who can open Grafana/Prometheus, comma-separated CIDRs"},
	{Name: "allowed_cidrs", Kind: "list", Default: "0.0.0.0/0", Help: "Who can reach the booking API on port 80"},
	{Name: "booking_cpu", Kind: "number", Default: "256", Help: "Task CPU units (256 = 0.25 vCPU, same as the HW9 baselines)"},
	{Name: "booking_memory", Kind: "number", Default: "512", Help: "Task memory in MiB"},
	{Name: "loadgen_cpu", Kind: "number", Default: "2048", Help: "In-region Locust task CPU units (4096 = 4 vCPU, so 8 booking tasks aren't limited by the load generator)"},
	{Name: "loadgen_memory", Kind: "number", Default: "4096", Help: "In-region Locust task memory in MiB (8192 with loadgen_cpu=4096)"},
}

func findSetting(name string) (setting, bool) {
	for _, s := range schema {
		if s.Name == name {
			return s, true
		}
	}
	return setting{}, false
}

func (a *App) loadSettings() (map[string]any, error) {
	data, err := os.ReadFile(a.path(settingsFile))
	if errors.Is(err, os.ErrNotExist) {
		return map[string]any{}, nil
	}
	if err != nil {
		return nil, err
	}
	m := map[string]any{}
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", settingsFile, err)
	}
	return m, nil
}

func (a *App) saveSettings(m map[string]any) error {
	data, err := json.MarshalIndent(m, "", "  ") // map keys come out sorted
	if err != nil {
		return err
	}
	return os.WriteFile(a.path(settingsFile), append(data, '\n'), 0o644)
}

// parseValue turns what someone typed into the JSON value Terraform expects.
// An empty string means "remove it, use the default".
func parseValue(s setting, raw string) (any, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	switch s.Kind {
	case "number":
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, fmt.Errorf("%s needs a number", s.Name)
		}
		return n, nil
	case "bool":
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("%s needs true or false", s.Name)
		}
		return b, nil
	case "list":
		var out []any
		for _, p := range strings.Split(raw, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		return out, nil
	case "map":
		out := map[string]any{}
		for _, p := range strings.Split(raw, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
			if !ok || strings.TrimSpace(k) == "" {
				return nil, fmt.Errorf("%s: %q is not KEY=VALUE", s.Name, p)
			}
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
		return out, nil
	default:
		if len(s.Choices) > 0 && !contains(s.Choices, raw) {
			return nil, fmt.Errorf("%s must be one of %s", s.Name, strings.Join(s.Choices, ", "))
		}
		return raw, nil
	}
}

// formatValue is the inverse of parseValue, for showing and editing.
func formatValue(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case []any:
		parts := make([]string, len(t))
		for i, x := range t {
			parts[i] = fmt.Sprint(x)
		}
		return strings.Join(parts, ",")
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = fmt.Sprintf("%s=%v", k, t[k])
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(t)
	}
}

// applySets handles --set name=value (repeatable), saving each into the settings file.
func (a *App) applySets(sets []string) error {
	if len(sets) == 0 {
		return nil
	}
	m, err := a.loadSettings()
	if err != nil {
		return err
	}
	for _, kv := range sets {
		name, raw, ok := strings.Cut(kv, "=")
		s, known := findSetting(name)
		if !ok || !known {
			return fmt.Errorf("--set %s: unknown setting (./setup.sh settings lists them)", kv)
		}
		v, err := parseValue(s, raw)
		if err != nil {
			return err
		}
		if v == nil {
			delete(m, name)
			a.ui.OK("%s back to its default (%s)", name, s.Default)
		} else {
			m[name] = v
			a.ui.OK("%s = %s", name, formatValue(v))
		}
	}
	return a.saveSettings(m)
}

// showSettings prints every setting with its current value.
func (a *App) showSettings(m map[string]any) {
	rows := [][]string{{"setting", "value", "meaning"}}
	for _, s := range schema {
		val := sDim.Render("default (" + s.Default + ")")
		if v, ok := m[s.Name]; ok {
			val = sBold.Render(formatValue(v))
		}
		rows = append(rows, []string{s.Name, val, sDim.Render(s.Help)})
	}
	a.ui.Table(rows)
}

// settingsMenu edits settings one at a time until "save and exit".
func (a *App) settingsMenu(ctx context.Context) error {
	m, err := a.loadSettings()
	if err != nil {
		return err
	}
	for {
		a.ui.Header("Settings (" + settingsFile + ")")
		a.showSettings(m)

		var choice string
		opts := []huh.Option[string]{huh.NewOption("Save and exit", "save"), huh.NewOption("Exit without saving", "quit")}
		for _, s := range schema {
			cur := "default"
			if v, ok := m[s.Name]; ok {
				cur = formatValue(v)
			}
			opts = append(opts, huh.NewOption(fmt.Sprintf("%-34s %s", s.Name, cur), s.Name))
		}
		if err := huh.NewForm(huh.NewGroup(huh.NewSelect[string]().Title("Change which setting?").Options(opts...).Value(&choice))).Run(); err != nil {
			return err
		}
		switch choice {
		case "quit":
			return nil
		case "save":
			if err := a.saveSettings(m); err != nil {
				return err
			}
			a.ui.OK("saved %s. Run ./setup.sh deploy to apply it.", settingsFile)
			return nil
		}

		s, _ := findSetting(choice)
		raw := formatValue(m[choice])
		var field huh.Field
		if len(s.Choices) > 0 || s.Kind == "bool" {
			choices := s.Choices
			if s.Kind == "bool" {
				choices = []string{"true", "false"}
			}
			opts := []huh.Option[string]{huh.NewOption("(default: "+s.Default+")", "")}
			for _, c := range choices {
				opts = append(opts, huh.NewOption(c, c))
			}
			field = huh.NewSelect[string]().Title(s.Name).Description(s.Help).Options(opts...).Value(&raw)
		} else {
			field = huh.NewInput().Title(s.Name).Description(s.Help + "  (empty = default: " + s.Default + ")").Value(&raw).
				Validate(func(v string) error { _, err := parseValue(s, v); return err })
		}
		if err := huh.NewForm(huh.NewGroup(field)).Run(); err != nil {
			return err
		}
		v, _ := parseValue(s, raw)
		if v == nil {
			delete(m, choice)
		} else {
			m[choice] = v
		}
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
