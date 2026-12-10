package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// TUI is the full-screen view for deploy and destroy: the steps on the left, every line
// the step prints and every command's output on the right, dialogs for questions.
// The work runs in its own goroutine and talks to the screen through messages.
type TUI struct {
	title   string
	logPath string
	p       *tea.Program
	quit    chan struct{} // closed when the screen closes
	once    sync.Once
	onStop  func() // cancels the work when the person asks to stop

	mu      sync.Mutex
	partial bytes.Buffer // a log line not finished yet
	boxes   []tuiBox
}

type tuiBox struct {
	title string
	rows  [][2]string
}

func newTUI(title, logPath string, onStop func()) *TUI {
	t := &TUI{title: title, logPath: logPath, onStop: onStop, quit: make(chan struct{})}
	t.p = tea.NewProgram(newTUIModel(t), tea.WithAltScreen(), tea.WithMouseCellMotion())
	return t
}

// Run shows the screen until the person closes it.
func (t *TUI) Run() error {
	_, err := t.p.Run()
	t.once.Do(func() { close(t.quit) })
	return err
}

func (t *TUI) send(m tea.Msg) {
	select {
	case <-t.quit:
	default:
		t.p.Send(m)
	}
}

// Finish tells the screen the work ended (err == nil: success).
func (t *TUI) Finish(err error) { t.send(finishMsg{err: err}) }

// ---- Display

func (t *TUI) TTY() bool            { return true }
func (t *TUI) Plan(titles []string) { t.send(planMsg{titles: titles}) }
func (t *TUI) Step(i, n int, title, why string) {
	t.send(stepMsg{i: i - 1, title: title, why: why})
}
func (t *TUI) Header(title string)          { t.send(lineMsg{kHeader, title}) }
func (t *TUI) OK(format string, a ...any)   { t.send(lineMsg{kOK, fmt.Sprintf(format, a...)}) }
func (t *TUI) Warn(format string, a ...any) { t.send(lineMsg{kWarn, fmt.Sprintf(format, a...)}) }
func (t *TUI) Err(format string, a ...any)  { t.send(lineMsg{kErr, fmt.Sprintf(format, a...)}) }
func (t *TUI) Info(format string, a ...any) { t.send(lineMsg{kInfo, fmt.Sprintf(format, a...)}) }
func (t *TUI) Dim(format string, a ...any)  { t.send(lineMsg{kDim, fmt.Sprintf(format, a...)}) }

func (t *TUI) KV(rows [][2]string) {
	for _, l := range kvLines(rows) {
		t.send(lineMsg{kInfo, l})
	}
}

func (t *TUI) Table(rows [][]string) {
	for _, l := range tableLines(rows) {
		t.send(lineMsg{kInfo, l})
	}
}

// Box shows a result block, and keeps it to print after the screen closes.
func (t *TUI) Box(title string, rows [][2]string) {
	t.mu.Lock()
	t.boxes = append(t.boxes, tuiBox{title, rows})
	t.mu.Unlock()
	t.Header(title)
	t.KV(rows)
}

func (t *TUI) Boxes() []tuiBox {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]tuiBox(nil), t.boxes...)
}

// Confirm asks in a dialog and waits for y or n.
func (t *TUI) Confirm(question string) error {
	ch := make(chan bool, 1)
	t.send(confirmMsg{q: question, reply: ch})
	select {
	case yes := <-ch:
		if yes {
			return nil
		}
		return errors.New("stopped; nothing was changed")
	case <-t.quit:
		return errors.New("stopped")
	}
}

// Log is a writer whose lines appear in the log pane ("$ ..." lines as commands).
func (t *TUI) Log() io.Writer { return tuiLog{t} }

type tuiLog struct{ t *TUI }

var ansi = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)

func (w tuiLog) Write(p []byte) (int, error) {
	t := w.t
	t.mu.Lock()
	t.partial.Write(p)
	var lines []string
	for {
		b := t.partial.Bytes()
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			break
		}
		line := string(b[:i])
		if j := strings.LastIndexByte(line, '\r'); j >= 0 { // progress redraws: keep the last
			line = line[j+1:]
		}
		lines = append(lines, ansi.ReplaceAllString(line, ""))
		t.partial.Next(i + 1)
	}
	t.mu.Unlock()
	for _, l := range lines {
		kind := kRaw
		if strings.HasPrefix(l, "$ ") {
			kind = kCmd
		}
		t.send(lineMsg{kind, l})
	}
	return len(p), nil
}

// Live shows its status under the running step, and its result in the log.
func (t *TUI) Live(label string) Progress {
	t.send(liveMsg{text: label})
	return &tuiLive{t: t, label: label, start: time.Now()}
}

type tuiLive struct {
	t     *TUI
	label string
	start time.Time
}

func (l *tuiLive) Set(format string, a ...any) {
	l.t.send(liveMsg{text: l.label + " · " + fmt.Sprintf(format, a...)})
}

func (l *tuiLive) Line(s string) { l.t.send(lineMsg{kDim, s}) }

func (l *tuiLive) Stop(ok bool, format string, a ...any) {
	msg := l.label
	if format != "" {
		msg += " · " + fmt.Sprintf(format, a...)
	}
	msg += sDim.Render("  " + elapsed(time.Since(l.start)))
	kind := kOK
	if !ok {
		kind = kErr
	}
	l.t.send(liveMsg{})
	l.t.send(lineMsg{kind, msg})
}

// ---- messages

type lineKind int

const (
	kInfo lineKind = iota
	kOK
	kWarn
	kErr
	kDim
	kHeader
	kCmd
	kRaw
)

type (
	planMsg struct{ titles []string }
	stepMsg struct {
		i          int
		title, why string
	}
	lineMsg struct {
		kind lineKind
		text string
	}
	liveMsg    struct{ text string }
	confirmMsg struct {
		q     string
		reply chan bool
	}
	finishMsg struct{ err error }
	tickMsg   time.Time
	logClosed struct{}
)

// ---- model

type stepStatus int

const (
	stPending stepStatus = iota
	stRunning
	stDone
	stFailed
)

type stepView struct {
	title, why string
	status     stepStatus
	start      time.Time
	dur        time.Duration
}

type logLine struct {
	kind lineKind
	text string
}

const (
	leftWidth = 34   // inside the left panel's border
	maxLines  = 6000 // log pane keeps the last lines; the log file has everything
)

type tuiModel struct {
	t        *TUI
	w, h     int
	steps    []stepView
	live     string // status of the running step's long task
	lines    []logLine
	vp       viewport.Model
	follow   bool // keep the log scrolled to the newest line
	dirty    bool
	frame    int
	started  time.Time
	confirm  *confirmMsg
	askStop  bool
	stopping bool
	finished bool
	err      error
}

func newTUIModel(t *TUI) *tuiModel {
	return &tuiModel{t: t, follow: true, started: time.Now(), vp: viewport.New(80, 20)}
}

func tick() tea.Cmd {
	return tea.Tick(120*time.Millisecond, func(t time.Time) tea.Msg { return tickMsg(t) })
}

func (m *tuiModel) Init() tea.Cmd { return tick() }

func (m *tuiModel) bodyHeight() int { return max(6, m.h-2) }            // minus title and help rows
func (m *tuiModel) rightWidth() int { return max(20, m.w-leftWidth-4) } // inside the right border
func (m *tuiModel) dialogHeight() int {
	if m.confirm != nil || m.askStop {
		return 5
	}
	return 0
}

func (m *tuiModel) layout() {
	m.vp.Width = m.rightWidth()
	m.vp.Height = max(2, m.bodyHeight()-3-m.dialogHeight()) // border (2) + pane title (1)
	m.dirty = true
}

// refresh re-wraps the log to the pane width.
func (m *tuiModel) refresh() {
	w := m.rightWidth()
	wrap := lipgloss.NewStyle().Width(w)
	var b strings.Builder
	for i, l := range m.lines {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(wrap.Render(styleLine(l)))
	}
	atBottom := m.follow
	m.vp.SetContent(b.String())
	if atBottom {
		m.vp.GotoBottom()
	}
	m.dirty = false
}

func styleLine(l logLine) string {
	switch l.kind {
	case kOK:
		return okLine(l.text)
	case kWarn:
		return warnLine(l.text)
	case kErr:
		return errLine(l.text)
	case kDim:
		return sDim.Render(l.text)
	case kHeader:
		return "\n" + sTitle.Render("━━ "+l.text)
	case kCmd:
		return sAccent.Render(l.text)
	case kRaw:
		return sDim.Render("│ ") + l.text
	}
	return l.text
}

func (m *tuiModel) add(kind lineKind, text string) {
	m.lines = append(m.lines, logLine{kind, text})
	if len(m.lines) > maxLines {
		m.lines = m.lines[len(m.lines)-maxLines:]
	}
	m.dirty = true
}

func (m *tuiModel) running() int {
	for i, s := range m.steps {
		if s.status == stRunning {
			return i
		}
	}
	return -1
}

func (m *tuiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.w, m.h = msg.Width, msg.Height
		m.layout()
	case tickMsg:
		m.frame++
		if m.dirty {
			m.refresh()
		}
		return m, tick()
	case planMsg:
		m.steps = make([]stepView, len(msg.titles))
		for i, t := range msg.titles {
			m.steps[i] = stepView{title: t}
		}
	case stepMsg:
		for len(m.steps) <= msg.i {
			m.steps = append(m.steps, stepView{})
		}
		for j := range m.steps {
			if m.steps[j].status == stRunning {
				m.steps[j].status, m.steps[j].dur = stDone, time.Since(m.steps[j].start)
			}
		}
		s := &m.steps[msg.i]
		s.title, s.why, s.status, s.start = msg.title, msg.why, stRunning, time.Now()
		m.live = ""
		m.add(kHeader, fmt.Sprintf("[%d/%d] %s", msg.i+1, len(m.steps), msg.title))
		if msg.why != "" {
			m.add(kDim, msg.why)
		}
	case lineMsg:
		m.add(msg.kind, msg.text)
	case liveMsg:
		m.live = msg.text
	case confirmMsg:
		m.confirm = &msg
		m.layout()
	case finishMsg:
		m.finished, m.err, m.live = true, msg.err, ""
		if i := m.running(); i >= 0 {
			m.steps[i].dur = time.Since(m.steps[i].start)
			m.steps[i].status = stDone
			if msg.err != nil {
				m.steps[i].status = stFailed
			}
		}
		if msg.err != nil {
			m.add(kErr, msg.err.Error())
		}
		m.askStop = false
		m.layout()
	case logClosed:
		m.dirty = true
	case tea.MouseMsg:
		var cmd tea.Cmd
		m.vp, cmd = m.vp.Update(msg)
		m.follow = m.vp.AtBottom()
		return m, cmd
	case tea.KeyMsg:
		return m, m.key(msg)
	}
	return m, nil
}

func (m *tuiModel) key(k tea.KeyMsg) tea.Cmd {
	s := k.String()
	switch {
	case m.confirm != nil:
		switch s {
		case "y", "Y", "enter":
			m.confirm.reply <- true
			m.confirm = nil
		case "n", "N", "esc":
			m.confirm.reply <- false
			m.confirm = nil
		case "ctrl+c":
			m.confirm.reply <- false
			m.confirm = nil
		}
		m.layout()
		return nil
	case m.askStop:
		switch s {
		case "y", "Y", "enter":
			m.askStop, m.stopping = false, true
			m.add(kWarn, "stopping: the running command gets an interrupt and finishes its current call (Terraform saves its state)")
			m.t.onStop()
		case "n", "N", "esc":
			m.askStop = false
		}
		m.layout()
		return nil
	}

	switch s {
	case "q", "ctrl+c", "esc":
		if m.finished || (m.stopping && s == "ctrl+c") {
			return tea.Quit
		}
		if !m.stopping {
			m.askStop = true
			m.layout()
		}
	case "up", "k":
		m.vp.LineUp(1)
		m.follow = false
	case "down", "j":
		m.vp.LineDown(1)
		m.follow = m.vp.AtBottom()
	case "pgup", "b":
		m.vp.HalfViewUp()
		m.follow = false
	case "pgdown", " ":
		m.vp.HalfViewDown()
		m.follow = m.vp.AtBottom()
	case "home", "g":
		m.vp.GotoTop()
		m.follow = false
	case "end", "G", "f":
		m.follow = true
		m.vp.GotoBottom()
	case "o":
		if m.t.logPath != "" {
			pager := os.Getenv("PAGER")
			if pager == "" {
				pager = "less"
			}
			c := exec.Command(pager, m.t.logPath)
			if pager == "less" {
				c = exec.Command("less", "-R", "+G", m.t.logPath)
			}
			return tea.ExecProcess(c, func(error) tea.Msg { return logClosed{} })
		}
	}
	return nil
}

// ---- view

var (
	panelSt  = lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(lipgloss.Color("240"))
	dialogSt = lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(lipgloss.Color("214")).Padding(0, 1)
)

func (m *tuiModel) View() string {
	if m.w == 0 {
		return ""
	}
	// title bar
	state := sAccent.Render(spinner[m.frame%len(spinner)] + " running")
	switch {
	case m.finished && m.err == nil:
		state = sOK.Render("✓ done")
	case m.finished:
		state = sErr.Render("✗ stopped")
	case m.stopping:
		state = sWarn.Render(spinner[m.frame%len(spinner)] + " stopping")
	}
	title := sTitle.Render(" surge-proof clinic") + sDim.Render(" · ") + sBold.Render(m.t.title) +
		sDim.Render("  "+elapsed(time.Since(m.started))) + "   " + state
	title = lipgloss.NewStyle().MaxWidth(m.w).Render(title)

	// left: steps
	innerH := m.bodyHeight() - 2
	left := panelSt.Width(leftWidth).Height(innerH).Render(m.stepsView(innerH))

	// right: log (+ dialog)
	follow := sDim.Render("following")
	if !m.follow {
		follow = sWarn.Render("scrolled · f to follow")
	}
	right := sBold.Render("Log") + sDim.Render("  "+m.t.logPath+"  ") + follow + "\n" + m.vp.View()
	if d := m.dialog(); d != "" {
		right += "\n" + d
	}
	right = panelSt.Width(m.rightWidth()).Height(innerH).Render(right)

	// help
	help := "↑↓ pgup pgdn scroll · f follow · o full log · q stop"
	if m.finished {
		help = "↑↓ pgup pgdn scroll · o full log · q close (the summary stays in your terminal)"
	}
	return title + "\n" + lipgloss.JoinHorizontal(lipgloss.Top, left, right) + "\n" + sDim.Render(" "+help)
}

func (m *tuiModel) stepsView(height int) string {
	var b strings.Builder
	b.WriteString(sBold.Render("Steps") + "\n\n")
	for i, s := range m.steps {
		var mark, dur string
		name := s.title
		switch s.status {
		case stPending:
			mark, name = sDim.Render("○"), sDim.Render(s.title)
		case stRunning:
			mark, dur = sAccent.Render(spinner[m.frame%len(spinner)]), elapsed(time.Since(s.start))
			name = sBold.Render(s.title)
		case stDone:
			mark, dur = sOK.Render("✓"), elapsed(s.dur)
		case stFailed:
			mark, dur, name = sErr.Render("✗"), elapsed(s.dur), sErr.Render(s.title)
		}
		label := fmt.Sprintf("%s %d. %s", mark, i+1, name)
		pad := leftWidth - lipgloss.Width(label) - lipgloss.Width(dur)
		b.WriteString(label + strings.Repeat(" ", max(1, pad)) + sDim.Render(dur) + "\n")
		if s.status == stRunning && m.live != "" {
			live := lipgloss.NewStyle().Width(leftWidth - 4).Render(m.live)
			for _, l := range strings.Split(live, "\n") {
				b.WriteString("    " + sDim.Render(l) + "\n")
			}
		}
	}
	if m.finished {
		b.WriteString("\n")
		if m.err == nil {
			b.WriteString(sOK.Render("All steps done.") + "\n" + sDim.Render("Press q to close; the summary\nstays in your terminal."))
		} else {
			b.WriteString(sErr.Render("Stopped.") + "\n" + sDim.Render("The log on the right shows\nwhy. Press o for the full log."))
		}
	}
	return lipgloss.NewStyle().MaxHeight(height).Render(b.String())
}

func (m *tuiModel) dialog() string {
	w := min(70, m.rightWidth()-2)
	switch {
	case m.confirm != nil:
		return dialogSt.Width(w).Render(sBold.Render(m.confirm.q) + "\n" + sDim.Render("y yes · n no"))
	case m.askStop:
		return dialogSt.Width(w).Render(sBold.Render("Stop now?") + "\n" +
			sDim.Render("The running command finishes its current call; ./setup.sh destroy cleans up later. y stop · n keep going"))
	}
	return ""
}
