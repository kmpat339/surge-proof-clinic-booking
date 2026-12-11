// clinic-setup deploys and runs the surge-proof clinic booking stack on AWS Learner Lab,
// from one place: credentials, deploy/update, status, settings, experiments, destroy.
//
//	./setup.sh [deploy|status|settings|creds|tasks|fault|destroy] [options]
//
// Usually started through ./setup.sh at the repository root.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/charmbracelet/huh"
)

const usage = `Usage: ./setup.sh [mode] [options]

Modes
  (none)          welcome screen: pick what to do
  deploy          create the stack, or update only what changed on a running one
  status          what is running, versions, URLs, settings, cost
  grafana         open Grafana and Prometheus on localhost (private port-forward; Enter closes it)
  seed            wipe the slot table and fill it with open slots (do it after a deploy and before each run)
  loadtest ARGS   run a Locust test from inside AWS; ARGS are locust/run.sh's (--name, --shape, -e ...),
                  --host defaults to the ALB; results land in results/local/ like a laptop run
  settings        change settings (saved in infra/terraform/clinic.auto.tfvars.json)
  creds           paste a new Learner Lab session (AWS Details → AWS CLI)
  tasks N         E1: run exactly N booking tasks, wait until all are healthy
  fault [args]    E5: inject a fault (no args: pick one; args go to infra/scripts/fault-inject.sh)
  destroy         delete everything at the end of a session

Options
  --yes, -y          don't ask before terraform apply / destroy
  --fast             deploy: replace all booking tasks at once instead of one at a time
  --smoke            deploy: use the smoke-test server even if the root Dockerfile exists
  --set NAME=VALUE   deploy/settings: change a setting first (repeatable), e.g.
                     --set autoscaling_enabled=true --set health_check_interval=10
  --secrets          status: show the Grafana admin password
  --clinics N        seed: clinics (default: the last seed, or 3)
  --types LIST       seed: appointment types, comma-separated (default covid-vaccine,flu-shot)
  --slots-per-type M seed: slots per type, per clinic (default: the last seed, or 8)
  --table NAME       seed: a table other than the deployed one (e.g. DynamoDB Local with DYNAMODB_ENDPOINT)
  --help, -h         this text

Files (gitignored)
  infra/terraform/clinic.auto.tfvars.json   your settings
  infra/terraform/images.auto.tfvars.json   image tags of the last deploy
  .clinic/logs/<step>.log                   everything each step ran and printed
`

type options struct {
	mode    string
	args    []string // positional arguments after the mode
	yes     bool
	fast    bool
	smoke   bool
	secrets bool
	sets    []string

	// seed
	clinics, slotsPerType int
	types, table          string
}

func parse(argv []string) (options, error) {
	var o options
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		switch {
		case a == "--help" || a == "-h" || a == "help":
			o.mode = "help"
		case a == "--yes" || a == "-y":
			o.yes = true
		case a == "--fast":
			o.fast = true
		case a == "--smoke":
			o.smoke = true
		case a == "--secrets":
			o.secrets = true
		case a == "--set":
			if i+1 >= len(argv) {
				return o, errors.New("--set needs NAME=VALUE")
			}
			i++
			o.sets = append(o.sets, argv[i])
		case strings.HasPrefix(a, "--set="):
			o.sets = append(o.sets, strings.TrimPrefix(a, "--set="))
		case a == "--clinics" || a == "--slots-per-type" || a == "--types" || a == "--table":
			if i+1 >= len(argv) {
				return o, fmt.Errorf("%s needs a value", a)
			}
			i++
			v := argv[i]
			switch a {
			case "--types":
				o.types = strings.ReplaceAll(v, " ", "")
			case "--table":
				o.table = v
			default:
				n, err := strconv.Atoi(v)
				if err != nil || n < 1 {
					return o, fmt.Errorf("%s needs a whole number of 1 or more", a)
				}
				if a == "--clinics" {
					o.clinics = n
				} else {
					o.slotsPerType = n
				}
			}
		case o.mode == "fault" || o.mode == "loadtest":
			o.args = append(o.args, a) // everything after the mode belongs to fault-inject.sh / run.sh
		case strings.HasPrefix(a, "-"):
			return o, fmt.Errorf("unknown option %s", a)
		case o.mode == "":
			o.mode = a
		default:
			o.args = append(o.args, a)
		}
	}
	switch o.mode {
	case "", "help", "deploy", "status", "grafana", "seed", "loadtest", "settings", "creds", "tasks", "fault", "destroy":
		return o, nil
	}
	return o, fmt.Errorf("unknown mode %q", o.mode)
}

// App holds what every mode needs.
type App struct {
	root    string
	tfDir   string
	region  string
	project string
	ui      Display  // where output goes: the TUI during deploy/destroy, plain lines otherwise
	plain   *plainUI // the terminal itself (banner, forms, the summary after the TUI)
	run     *Runner
	opts    options
}

func (a *App) path(parts ...string) string {
	return filepath.Join(append([]string{a.root}, parts...)...)
}

func main() {
	opts, err := parse(os.Args[1:])
	if err != nil || opts.mode == "help" {
		fmt.Print(usage)
		if err != nil {
			fmt.Fprintln(os.Stderr, "\nerror:", err)
			os.Exit(2)
		}
		return
	}

	root, err := repoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	a := &App{root: root, tfDir: filepath.Join(root, "infra", "terraform"), region: "us-east-1", project: "clinic", opts: opts}
	a.plain = newPlainUI()
	a.ui = a.plain
	if s, err := a.loadSettings(); err == nil {
		if r, ok := s["aws_region"].(string); ok && r != "" {
			a.region = r
		}
	}
	// every aws call and the experiment scripts use the stack's region, whatever ~/.aws/config says
	a.run, err = newRunner(root, []string{"AWS_REGION=" + a.region, "AWS_DEFAULT_REGION=" + a.region, "AWS_PAGER="})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a.plain.Banner()
	if opts.mode == "" {
		err = a.welcome(ctx)
	} else {
		err = a.runMode(ctx, opts.mode, opts.args)
	}
	if err != nil {
		if errors.Is(err, huh.ErrUserAborted) || errors.Is(err, context.Canceled) {
			fmt.Println()
			a.ui.Dim("stopped")
			os.Exit(130)
		}
		fmt.Println()
		a.ui.Err("%v", err)
		os.Exit(1)
	}
}

func (a *App) runMode(ctx context.Context, mode string, args []string) error {
	switch mode {
	case "deploy":
		return a.full(ctx, "deploy", a.deploy)
	case "status":
		return a.status(ctx)
	case "grafana":
		return a.grafana(ctx)
	case "seed":
		return a.seed(ctx)
	case "loadtest":
		if len(args) == 0 {
			return errors.New("usage: ./setup.sh loadtest --name NAME [--shape step|spike|ramp] [run.sh options]; locust/README.md has examples")
		}
		return a.full(ctx, "loadtest", func(ctx context.Context) error { return a.loadtest(ctx, args) })
	case "settings":
		if len(a.opts.sets) > 0 || !a.ui.TTY() {
			if err := a.applySets(a.opts.sets); err != nil {
				return err
			}
			m, err := a.loadSettings()
			if err != nil {
				return err
			}
			a.ui.Header("Settings (" + settingsFile + ")")
			a.showSettings(m)
			return nil
		}
		return a.settingsMenu(ctx)
	case "creds":
		return a.creds(ctx)
	case "tasks":
		return a.tasks(ctx, args)
	case "fault":
		return a.fault(ctx, args)
	case "destroy":
		return a.full(ctx, "destroy", a.destroy)
	}
	return fmt.Errorf("unknown mode %q", mode)
}

// full runs deploy or destroy in the full-screen TUI on a terminal (plain lines
// otherwise). Credentials are checked first, on the plain terminal, so the paste form
// works; after the screen closes, the results and any error are printed to the terminal.
func (a *App) full(ctx context.Context, name string, work func(context.Context) error) error {
	if !a.plain.tty {
		return work(ctx)
	}
	if _, err := a.ensureCreds(ctx); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	logPath := filepath.Join(a.run.logDir, name+".log")
	rel, _ := filepath.Rel(a.root, logPath)
	t := newTUI(name, rel, cancel)

	a.ui, a.run.mirror = t, t.Log()
	defer func() { a.ui, a.run.mirror = a.plain, nil }()

	done := make(chan error, 1)
	go func() {
		err := work(ctx)
		t.Finish(err)
		done <- err
	}()
	if err := t.Run(); err != nil {
		cancel()
		return err
	}

	// closed while still running (Ctrl+C twice): stop the work and wait for it to wind down
	var werr error
	select {
	case werr = <-done:
	default:
		cancel()
		a.plain.Dim("stopping the running command…")
		werr = <-done
	}

	a.ui, a.run.mirror = a.plain, nil
	for _, b := range t.Boxes() {
		a.plain.Box(b.title, b.rows)
	}
	a.plain.Dim("full log: %s", rel)
	return werr
}

// welcome shows where things stand and a menu, and comes back to the menu after each action.
func (a *App) welcome(ctx context.Context) error {
	if !a.ui.TTY() {
		fmt.Print("\n" + usage)
		return a.status(ctx)
	}
	for {
		a.quickStatus(ctx)
		choice := ""
		menu := huh.NewSelect[string]().Title("What do you want to do?").Options(
			huh.NewOption("Deploy or update", "deploy"),
			huh.NewOption("Status: what's running, URLs, cost", "status"),
			huh.NewOption("Seed / reset the slot table", "seed"),
			huh.NewOption("Open Grafana and Prometheus (private port-forward)", "grafana"),
			huh.NewOption("Change settings", "settings"),
			huh.NewOption("Experiments: set booking task count (E1)", "tasks"),
			huh.NewOption("Experiments: inject a fault (E5)", "fault"),
			huh.NewOption("AWS credentials: paste a new Learner Lab session", "creds"),
			huh.NewOption("Destroy everything (end of session)", "destroy"),
			huh.NewOption("Quit", "quit"),
		).Value(&choice)
		if err := huh.NewForm(huh.NewGroup(menu)).Run(); err != nil {
			return err
		}
		if choice == "quit" {
			return nil
		}
		if err := a.runMode(ctx, choice, nil); err != nil {
			if errors.Is(err, huh.ErrUserAborted) || errors.Is(err, context.Canceled) {
				return err
			}
			a.ui.Err("%v", err)
		}
	}
}

// quickStatus is the one-line "where am I" above the menu.
func (a *App) quickStatus(ctx context.Context) {
	a.ui.Header("Now")
	id, err := a.identity(ctx)
	if err != nil {
		a.ui.Warn("AWS credentials %s", credsProblem(err))
		return
	}
	a.ui.OK("AWS: %s", id.who())
	if outs, err := a.outputs(ctx); err == nil && a.stackRunning(ctx, outs) {
		a.ui.OK("stack is up: %s · %s", str(outs, "alb_url"), a.costLine(ctx, outs))
	} else {
		a.ui.Info("nothing deployed")
	}
}

// repoRoot is the repository root, which holds infra/ (setup.sh passes it in).
func repoRoot() (string, error) {
	if r := os.Getenv("CLINIC_ROOT"); r != "" {
		return r, nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "infra", "terraform", "main.tf")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("run this from inside the surge-proof-clinic-booking repository")
		}
		dir = parent
	}
}
