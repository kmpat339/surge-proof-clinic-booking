package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/charmbracelet/huh"
)

// The experiment helpers stay bash scripts (infra/scripts/set-tasks.sh, infra/scripts/fault-inject.sh)
// so they can be run on their own during a test; these just collect the arguments.

// tasks sets a fixed number of booking tasks (E1) and waits until all are healthy.
func (a *App) tasks(ctx context.Context, args []string) error {
	if _, err := a.ensureCreds(ctx); err != nil {
		return err
	}
	n := ""
	if len(args) > 0 {
		n = args[0]
	} else if a.ui.TTY() {
		field := huh.NewSelect[string]().Title("How many booking tasks?").
			Description("E1 runs 1, 2, 4 and 8. Waits until exactly that many are healthy behind the ALB.").
			Options(huh.NewOptions("1", "2", "4", "8")...).Value(&n)
		if err := huh.NewForm(huh.NewGroup(field)).Run(); err != nil {
			return err
		}
	} else {
		return errors.New("usage: ./setup.sh tasks N")
	}
	v, err := strconv.Atoi(n)
	if err != nil || v < 1 {
		return fmt.Errorf("task count must be a whole number of 1 or more, not %q", n)
	}
	// remember it, so the next deploy keeps this count instead of resetting it
	settings, err := a.loadSettings()
	if err != nil {
		return err
	}
	settings["desired_count"] = float64(v)
	if err := a.saveSettings(settings); err != nil {
		return err
	}
	a.ui.Header("Set booking tasks to " + n)
	return a.run.Attach(ctx, "bash", a.path("infra", "scripts", "set-tasks.sh"), n)
}

// fault injects one E5 fault. With arguments they go straight to fault-inject.sh.
func (a *App) fault(ctx context.Context, args []string) error {
	if _, err := a.ensureCreds(ctx); err != nil {
		return err
	}
	if len(args) == 0 {
		if !a.ui.TTY() {
			return a.run.Attach(ctx, "bash", a.path("infra", "scripts", "fault-inject.sh"))
		}
		var err error
		if args, err = askFault(); err != nil {
			return err
		}
	}
	a.ui.Header("Fault injection")
	a.ui.Dim("start the Locust spike first; events are logged to results/local/faults.csv")
	return a.run.Attach(ctx, "bash", append([]string{a.path("infra", "scripts", "fault-inject.sh")}, args...)...)
}

func askFault() ([]string, error) {
	var kind, mode, count, label, delay string
	mode, count, delay = "stop", "1", "0"
	form := huh.NewForm(
		huh.NewGroup(huh.NewSelect[string]().Title("Which fault?").Options(
			huh.NewOption("F1  kill 1 booking task", "F1"),
			huh.NewOption("F2  kill 2 booking tasks at once", "F2"),
			huh.NewOption("F3  kill 2 tasks after a delay (mid-spike, while autoscaling reacts)", "F3"),
			huh.NewOption("F4  reboot Redis", "F4"),
			huh.NewOption("custom", "custom"),
		).Value(&kind)),
	)
	if err := form.Run(); err != nil {
		return nil, err
	}
	label = kind
	switch kind {
	case "F2":
		count = "2"
	case "F3":
		count, delay = "2", "90"
	case "F4":
		return []string{"reboot-redis", "--label", "F4"}, nil
	}
	more := huh.NewForm(huh.NewGroup(
		huh.NewSelect[string]().Title("How does the task fail?").Options(
			huh.NewOption("stop: ECS stops it (the ALB drains it at once)", "stop"),
			huh.NewOption("freeze: the server hangs; only the ALB health check notices", "freeze"),
		).Value(&mode),
		huh.NewInput().Title("Tasks to kill").Value(&count).Validate(positive),
		huh.NewInput().Title("Seconds to wait first").Value(&delay).Validate(nonNegative),
		huh.NewInput().Title("Label in faults.csv").Value(&label),
	))
	if err := more.Run(); err != nil {
		return nil, err
	}
	if mode == "freeze" {
		label += "h"
	}
	return []string{"kill-tasks", count, "--mode", mode, "--label", label, "--delay", delay}, nil
}

func positive(s string) error {
	if v, err := strconv.Atoi(s); err != nil || v < 1 {
		return errors.New("a whole number, 1 or more")
	}
	return nil
}

func nonNegative(s string) error {
	if v, err := strconv.Atoi(s); err != nil || v < 0 {
		return errors.New("a whole number, 0 or more")
	}
	return nil
}
