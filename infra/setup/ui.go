package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/huh"
	"github.com/charmbracelet/lipgloss"
	"github.com/charmbracelet/x/term"
)

// Display is everything a mode shows. deploy and destroy run inside the full-screen
// TUI (tui.go) on a terminal; everything else, and every mode without a terminal (CI,
// a pipe, NO_COLOR, TERM=dumb), uses plain lines (plainUI below).
type Display interface {
	Plan(titles []string)             // the step list, shown up front
	Step(i, n int, title, why string) // step i (1-based) starts
	Header(title string)
	OK(format string, a ...any)
	Warn(format string, a ...any)
	Err(format string, a ...any)
	Info(format string, a ...any)
	Dim(format string, a ...any)
	KV(rows [][2]string)
	Table(rows [][]string)
	Box(title string, rows [][2]string) // a result block, printed again after the TUI closes
	Live(label string) Progress
	Confirm(question string) error // nil = yes
	Log() io.Writer                // raw command output (the TUI's log pane)
	TTY() bool                     // a person can answer questions
}

// Progress is a long-running step's status line.
type Progress interface {
	Set(format string, a ...any)
	Line(s string)
	Stop(ok bool, format string, a ...any)
}

var (
	sTitle  = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("39"))
	sStep   = lipgloss.NewStyle().Bold(true)
	sOK     = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	sWarn   = lipgloss.NewStyle().Foreground(lipgloss.Color("214"))
	sErr    = lipgloss.NewStyle().Foreground(lipgloss.Color("203"))
	sDim    = lipgloss.NewStyle().Foreground(lipgloss.Color("245"))
	sBold   = lipgloss.NewStyle().Bold(true)
	sAccent = lipgloss.NewStyle().Foreground(lipgloss.Color("39"))
)

// isTerminal: stdin and stdout are a terminal that can draw colour and move the cursor.
func isTerminal() bool {
	return term.IsTerminal(os.Stdout.Fd()) && term.IsTerminal(os.Stdin.Fd()) &&
		os.Getenv("TERM") != "dumb" && os.Getenv("NO_COLOR") == ""
}

// ---- shared formatting

func okLine(s string) string   { return sOK.Render("✓") + " " + s }
func warnLine(s string) string { return sWarn.Render("!") + " " + s }
func errLine(s string) string  { return sErr.Render("✗") + " " + s }

// kvLines aligns "key  value" rows.
func kvLines(rows [][2]string) []string {
	width := 0
	for _, r := range rows {
		width = max(width, len(r[0]))
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = sDim.Render(r[0]+strings.Repeat(" ", width-len(r[0]))) + "  " + r[1]
	}
	return out
}

// tableLines aligns columns; the first row is the header.
func tableLines(rows [][]string) []string {
	if len(rows) == 0 {
		return nil
	}
	widths := make([]int, len(rows[0]))
	for _, r := range rows {
		for i, c := range r {
			if i < len(widths) {
				widths[i] = max(widths[i], lipgloss.Width(c))
			}
		}
	}
	out := make([]string, len(rows))
	for n, r := range rows {
		var b strings.Builder
		for i, c := range r {
			if i < len(widths) {
				b.WriteString(c + strings.Repeat(" ", widths[i]-lipgloss.Width(c)+2))
			}
		}
		line := strings.TrimRight(b.String(), " ")
		if n == 0 {
			line = sDim.Render(line)
		}
		out[n] = line
	}
	return out
}

// ---- plain lines

// plainUI prints line by line, with colour and a redrawn progress line on a terminal.
type plainUI struct {
	tty bool
	mu  sync.Mutex
}

func newPlainUI() *plainUI { return &plainUI{tty: isTerminal()} }

func (u *plainUI) print(s string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	fmt.Println(s)
}

// Banner is the first thing every mode shows.
func (u *plainUI) Banner() {
	u.print("")
	u.print(sTitle.Render("  ┏━┓╻ ╻┏━┓┏━╸┏━╸   ┏━┓┏━┓┏━┓┏━┓┏━╸   ┏━╸╻  ╻┏┓╻╻┏━╸"))
	u.print(sTitle.Render("  ┗━┓┃ ┃┣┳┛┃╺┓┣╸ ╺━╸┣━┛┣┳┛┃ ┃┃ ┃┣╸    ┃  ┃  ┃┃┗┫┃┃  "))
	u.print(sTitle.Render("  ┗━┛┗━┛╹┗╸┗━┛┗━╸   ╹  ╹┗╸┗━┛┗━┛╹     ┗━╸┗━╸╹╹ ╹╹┗━╸"))
	u.print(sDim.Render("  clinic booking that stays up, stays correct and stays fair in a rush"))
}

func (u *plainUI) TTY() bool            { return u.tty }
func (u *plainUI) Plan(titles []string) {}
func (u *plainUI) Log() io.Writer       { return io.Discard }

func (u *plainUI) Header(title string) {
	u.print("")
	u.print(sTitle.Render("━━ " + title))
}

func (u *plainUI) Step(i, n int, title, why string) {
	u.print("")
	line := sStep.Render(fmt.Sprintf("[%d/%d] %s", i, n, title))
	if why != "" {
		line += sDim.Render("  " + why)
	}
	u.print(line)
}

func (u *plainUI) OK(format string, a ...any)   { u.print("  " + okLine(fmt.Sprintf(format, a...))) }
func (u *plainUI) Warn(format string, a ...any) { u.print("  " + warnLine(fmt.Sprintf(format, a...))) }
func (u *plainUI) Err(format string, a ...any)  { u.print("  " + errLine(fmt.Sprintf(format, a...))) }
func (u *plainUI) Info(format string, a ...any) { u.print("  " + fmt.Sprintf(format, a...)) }
func (u *plainUI) Dim(format string, a ...any) {
	u.print("  " + sDim.Render(fmt.Sprintf(format, a...)))
}

func (u *plainUI) KV(rows [][2]string) {
	for _, l := range kvLines(rows) {
		u.print("  " + l)
	}
}

func (u *plainUI) Table(rows [][]string) {
	for _, l := range tableLines(rows) {
		u.print("  " + l)
	}
}

func (u *plainUI) Box(title string, rows [][2]string) {
	u.Header(title)
	u.KV(rows)
}

func (u *plainUI) Confirm(question string) error {
	if !u.tty {
		return errors.New("not a terminal: re-run with --yes to go ahead without asking")
	}
	ok := false
	if err := huh.NewForm(huh.NewGroup(huh.NewConfirm().Title(question).Affirmative("Yes").Negative("No").Value(&ok))).Run(); err != nil {
		return err
	}
	if !ok {
		return errors.New("stopped; nothing was changed")
	}
	return nil
}

// Live is a progress line for a long-running step: a spinner, the latest status and
// the elapsed time, redrawn in place on a terminal and printed every 15 s otherwise.
type Live struct {
	u         *plainUI
	label     string
	start     time.Time
	mu        sync.Mutex
	text      string
	lastPlain time.Time
	stop      chan struct{}
	done      chan struct{}
}

var spinner = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

func (u *plainUI) Live(label string) Progress {
	l := &Live{u: u, label: label, start: time.Now(), stop: make(chan struct{}), done: make(chan struct{})}
	if !u.tty {
		u.print("  … " + label)
		close(l.done)
		return l
	}
	go func() {
		defer close(l.done)
		t := time.NewTicker(120 * time.Millisecond)
		defer t.Stop()
		for i := 0; ; i++ {
			select {
			case <-l.stop:
				return
			case <-t.C:
				l.render(spinner[i%len(spinner)])
			}
		}
	}()
	return l
}

func (l *Live) render(frame string) {
	l.mu.Lock()
	text := l.text
	l.mu.Unlock()
	line := "  " + sAccent.Render(frame) + " " + l.label
	if text != "" {
		line += sDim.Render(" · ") + text
	}
	line += sDim.Render("  " + elapsed(time.Since(l.start)))
	l.u.mu.Lock()
	fmt.Print("\r\x1b[K" + truncate(line, termWidth()))
	l.u.mu.Unlock()
}

// Set replaces the status text.
func (l *Live) Set(format string, a ...any) {
	l.mu.Lock()
	l.text = fmt.Sprintf(format, a...)
	plainDue := !l.u.tty && time.Since(l.lastPlain) > 15*time.Second
	if plainDue {
		l.lastPlain = time.Now()
	}
	text := l.text
	l.mu.Unlock()
	if plainDue {
		l.u.print(fmt.Sprintf("    %s (%s)", text, elapsed(time.Since(l.start))))
	}
}

// Line prints a permanent line above the progress line.
func (l *Live) Line(s string) {
	l.u.mu.Lock()
	if l.u.tty {
		fmt.Print("\r\x1b[K")
	}
	fmt.Println("    " + s)
	l.u.mu.Unlock()
}

// Stop ends the progress line with a final ✓ or ✗ line.
func (l *Live) Stop(ok bool, format string, a ...any) {
	if l.u.tty {
		close(l.stop)
	}
	<-l.done
	msg := l.label
	if format != "" {
		msg += sDim.Render(" · ") + fmt.Sprintf(format, a...)
	}
	msg += sDim.Render("  " + elapsed(time.Since(l.start)))
	if ok {
		msg = okLine(msg)
	} else {
		msg = errLine(msg)
	}
	l.u.mu.Lock()
	if l.u.tty {
		fmt.Print("\r\x1b[K")
	}
	fmt.Println("  " + msg)
	l.u.mu.Unlock()
}

func elapsed(d time.Duration) string {
	d = d.Round(time.Second)
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
}

func termWidth() int {
	if w, _, err := term.GetSize(os.Stdout.Fd()); err == nil && w > 20 {
		return w
	}
	return 120
}

// truncate shortens a styled line to fit the terminal, so the live line never wraps.
func truncate(s string, width int) string {
	if lipgloss.Width(s) <= width-1 {
		return s
	}
	return lipgloss.NewStyle().MaxWidth(width - 1).Render(s)
}
