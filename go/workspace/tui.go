// Interactive TUI for the single-remote workspace worker. The TUI is a thin
// client of the same profile/runtime files the CLI uses: it never owns the
// worker loop itself, so closing it leaves the detached daemon running.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	xterm "golang.org/x/term"

	"github.com/niq-run/niq/app/client/tui/keys"
	"github.com/niq-run/niq/app/client/tui/screen"
	"github.com/niq-run/niq/app/client/tui/stdin"
	"github.com/niq-run/niq/app/client/tui/term"
)

type tuiMode int

const (
	tuiDashboard tuiMode = iota
	tuiSetup
)

type setupField struct {
	label  string
	value  string
	secret bool
}

type tuiResult struct {
	notice string
	err    error
}

type tuiState struct {
	version     string
	profilePath string
	profile     *Profile
	scr         *screen.Screen

	mode        tuiMode
	fields      []setupField
	focus       int
	setupNotice string

	report   StatusReport
	logs     []string
	notice   string
	noticeOK bool
	starting bool
	actions  chan tuiResult
}

func errIsNotTerminal() error {
	return errors.New("interactive TUI requires a terminal (try `niq-workspace status` or `niq-workspace run`)")
}

// runTUI opens the interactive dashboard/setup screen and drives the
// background daemon through StartDaemon/stopDaemon.
func runTUI(ctx context.Context, _ io.Writer, _ io.Writer, version string) error {
	fd := int(os.Stdin.Fd())
	if !xterm.IsTerminal(fd) || !xterm.IsTerminal(int(os.Stdout.Fd())) {
		return errIsNotTerminal()
	}
	raw, err := xterm.MakeRaw(fd)
	if err != nil {
		return err
	}
	defer xterm.Restore(fd, raw)

	scr := screen.NewScreen(os.Stdout, fd)
	scr.Start()
	defer scr.Stop()

	_, instanceDir, pPath, exists, err := resolveInstance("", os.LookupEnv)
	if err != nil {
		return err
	}
	var profile *Profile
	if exists {
		profile, exists, err = LoadProfile(pPath)
		if err != nil {
			return err
		}
	}

	s := &tuiState{
		version:     version,
		profilePath: pPath,
		scr:         scr,
		actions:     make(chan tuiResult, 4),
	}
	if exists && profile != nil && profile.Validate() == nil {
		s.profile = profile
		s.mode = tuiDashboard
		s.refresh()
		if !s.report.Running {
			s.beginStart()
		}
	} else {
		s.mode = tuiSetup
		s.fields = defaultSetupFields(profile, instanceDir)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	keyCh := make(chan keys.Press, 32)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		keys.ReadKeys(ctx, keyCh)
	}()

	s.render()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	quit := false
	for !quit {
		select {
		case <-ctx.Done():
			quit = true
		case p := <-keyCh:
			quit = s.handleKey(p)
			s.render()
		case res := <-s.actions:
			s.starting = false
			if res.err != nil {
				s.notice = oneLine(res.err.Error())
				s.noticeOK = false
			} else {
				s.notice = res.notice
				s.noticeOK = true
			}
			s.refresh()
			s.render()
		case <-ticker.C:
			s.scr.Measure()
			s.refresh()
			s.render()
		}
	}

	// Leave the screen promptly: the daemon lives in its own session and keeps
	// running after this TUI (and possibly its terminal) goes away.
	cancel()
	_ = stdin.SetDeadline(time.Now())
	<-readDone
	_ = stdin.SetDeadline(time.Time{})
	return nil
}

func defaultSetupFields(existing *Profile, instanceDir string) []setupField {
	cwd, _ := os.Getwd()
	mounts := cwd
	approver := DefaultApprover
	bus, id, cred := "", "", ""
	if existing != nil {
		bus, id, cred = existing.BusURL, existing.WorkerID, existing.Credential
	}
	if instanceDir != "" {
		if decl, ok, err := OpenDeclarationView(filepath.Join(instanceDir, "config.json")); err == nil && ok && decl != nil {
			if got := decl.Mounts(); len(got) > 0 {
				mounts = strings.Join(got, ", ")
			}
			approver = decl.Approver()
		}
	}
	return []setupField{
		{label: "Bus URL", value: bus},
		{label: "Worker ID", value: id},
		{label: "Credential", value: cred, secret: true},
		{label: "Mounts", value: mounts},
		{label: "Approver", value: approver},
	}
}

func (s *tuiState) refresh() {
	if s.profile != nil {
		instanceDir := ""
		if s.profilePath != "" {
			instanceDir = filepath.Dir(s.profilePath)
		}
		s.report = collectStatus(s.profile, instanceDir)
		s.logs = logTail(s.report.LogPath, 200)
	} else {
		s.report = collectStatus(nil, "")
		s.logs = nil
	}
}

func (s *tuiState) beginStart() {
	if s.starting || s.profile == nil {
		return
	}
	s.starting = true
	s.notice = "starting background worker…"
	s.noticeOK = true
	profile := *s.profile
	path := s.profilePath
	go func() {
		_, err := StartDaemon(path, &profile)
		s.actions <- tuiResult{notice: "worker started", err: err}
	}()
}

func (s *tuiState) beginRestart() {
	if s.starting || s.profile == nil {
		return
	}
	s.starting = true
	s.notice = "restarting background worker…"
	s.noticeOK = true
	profile := *s.profile
	path := s.profilePath
	go func() {
		if _, err := stopDaemon(filepath.Dir(path)); err != nil {
			s.actions <- tuiResult{err: err}
			return
		}
		_, err := StartDaemon(path, &profile)
		s.actions <- tuiResult{notice: "worker restarted", err: err}
	}()
}

func (s *tuiState) beginStop() {
	if s.starting || s.profile == nil {
		return
	}
	s.starting = true
	s.notice = "stopping background worker…"
	s.noticeOK = true
	path := s.profilePath
	go func() {
		stopped, err := stopDaemon(filepath.Dir(path))
		msg := "worker stopped"
		if !stopped {
			msg = "worker was not running"
		}
		s.actions <- tuiResult{notice: msg, err: err}
	}()
}

func (s *tuiState) openSetup() {
	s.mode = tuiSetup
	instanceDir := ""
	if s.profilePath != "" {
		instanceDir = filepath.Dir(s.profilePath)
	}
	s.fields = defaultSetupFields(s.profile, instanceDir)
	if s.profile != nil {
		s.focus = 0
	} else {
		s.focus = 0
	}
	s.setupNotice = ""
	s.notice = ""
}

func (s *tuiState) handleKey(p keys.Press) bool {
	if s.mode == tuiSetup {
		return s.handleSetupKey(p)
	}
	return s.handleDashboardKey(p)
}

func (s *tuiState) handleDashboardKey(p keys.Press) bool {
	switch p.Kind {
	case keys.PressInterrupt:
		return true
	case keys.PressRune:
		switch p.R {
		case 'q':
			return true
		case 'r':
			s.beginRestart()
		case 's':
			s.beginStop()
		case 'c':
			s.openSetup()
		}
	}
	return false
}

func (s *tuiState) handleSetupKey(p keys.Press) bool {
	switch p.Kind {
	case keys.PressInterrupt:
		return true
	case keys.PressEsc:
		if s.profile != nil {
			s.mode = tuiDashboard
			s.setupNotice = ""
			return false
		}
		return true
	case keys.PressTab, keys.PressDown:
		s.focus = (s.focus + 1) % len(s.fields)
		return false
	case keys.PressBacktab, keys.PressUp:
		s.focus = (s.focus - 1 + len(s.fields)) % len(s.fields)
		return false
	case keys.PressEnter:
		if s.focus < len(s.fields)-1 {
			s.focus++
			return false
		}
		s.submitSetup()
		return false
	case keys.PressBackspace:
		v := s.fields[s.focus].value
		if v != "" {
			runes := []rune(v)
			s.fields[s.focus].value = string(runes[:len(runes)-1])
		}
		return false
	case keys.PressKillStart, keys.PressKillEnd, keys.PressKillWord:
		s.fields[s.focus].value = ""
		return false
	case keys.PressPaste:
		s.applyPaste(p.Text)
		return false
	case keys.PressRune:
		s.fields[s.focus].value += string(p.R)
		return false
	}
	return false
}

func (s *tuiState) applyPaste(text string) {
	if text == "" {
		return
	}
	if strings.Contains(text, EnvBusURL) || strings.Contains(text, EnvWorkerCred) || strings.Contains(text, `"bus_url"`) {
		if vals, err := parseConnectText(text); err == nil {
			if v := vals[EnvBusURL]; v != "" {
				s.fields[0].value = v
			}
			if v := vals[EnvWorkerID]; v != "" {
				s.fields[1].value = v
			}
			if v := vals[EnvWorkerCred]; v != "" {
				s.fields[2].value = v
			}
			s.setupNotice = "connect block loaded"
			return
		}
	}
	// Single-line paste into the focused field.
	text = strings.ReplaceAll(text, "\r", "")
	text = strings.ReplaceAll(text, "\n", "")
	s.fields[s.focus].value += text
}

func (s *tuiState) submitSetup() {
	bus := strings.TrimSpace(s.fields[0].value)
	id := strings.TrimSpace(s.fields[1].value)
	cred := strings.TrimSpace(s.fields[2].value)
	mountsRaw := strings.TrimSpace(s.fields[3].value)
	approver := strings.TrimSpace(s.fields[4].value)
	if bus == "" || id == "" || cred == "" {
		s.setupNotice = "bus URL, worker ID and credential are required"
		return
	}
	mounts := NormalizeMounts([]string{mountsRaw})
	if mountsRaw == "" {
		if wd, err := os.Getwd(); err == nil {
			mounts = []string{filepath.Clean(wd)}
		}
	} else {
		parts, err := parseMountsList(mountsRaw)
		if err != nil {
			s.setupNotice = "mounts: " + err.Error()
			return
		}
		mounts = NormalizeMounts(parts)
	}
	if len(mounts) == 0 {
		s.setupNotice = "mounts: at least one directory is required"
		return
	}
	if approver == "" {
		approver = DefaultApprover
	}
	workerFile := s.profilePath
	var instanceDir string
	if workerFile != "" {
		instanceDir = filepath.Dir(workerFile)
	} else {
		instanceName := strings.TrimSpace(os.Getenv(EnvInstance))
		if instanceName == "" {
			instanceName = id
		}
		instanceDir = instanceDirFor(instanceName)
		workerFile = workerFilePath(instanceDir)
	}
	instanceDir, err := ensureDir(instanceDir)
	if err != nil {
		s.setupNotice = "save instance: " + oneLine(err.Error())
		return
	}
	workerFile = workerFilePath(instanceDir)
	configPath := configFilePath(instanceDir)
	if err := SaveProfile(workerFile, Profile{
		Version:    profileVersion,
		Type:       WorkerType,
		BusURL:     bus,
		WorkerID:   id,
		Credential: cred,
	}); err != nil {
		s.setupNotice = "save worker: " + oneLine(err.Error())
		return
	}
	decl, existed, err := OpenConfigStore(configPath, mounts, approver, "readwrite")
	if err != nil {
		s.setupNotice = "save config: " + oneLine(err.Error())
		return
	}
	if existed {
		if err := decl.Patch(map[string]any{"mounts": mounts, "approver": approver}); err != nil {
			s.setupNotice = "save config: " + oneLine(err.Error())
			return
		}
	}
	p := Profile{
		Version:    profileVersion,
		Type:       WorkerType,
		BusURL:     bus,
		WorkerID:   id,
		Credential: cred,
	}
	s.profilePath = workerFile
	s.profile = &p
	s.mode = tuiDashboard
	s.setupNotice = ""
	s.notice = "worker saved"
	s.noticeOK = true
	s.refresh()
	s.beginStart()
}

func (s *tuiState) render() {
	if s.mode == tuiSetup {
		s.renderSetup()
		return
	}
	s.renderDashboard()
}

func (s *tuiState) renderSetup() {
	lines := []string{
		term.BrandBold("niq-workspace") + " " + term.Dim(s.version),
		"",
		"  " + term.Bold("Connect a remote workspace worker"),
		"  " + term.Dim("Paste the gateway's connect block into any field, or fill the values below."),
		"",
	}
	fieldRows := make([]int, len(s.fields))
	for i, f := range s.fields {
		marker := "  "
		if i == s.focus {
			marker = term.Brand("▸ ")
		}
		label := fmt.Sprintf("%-12s", f.label)
		value := f.value
		if f.secret {
			value = strings.Repeat("•", len([]rune(f.value)))
		}
		line := marker + term.Bold(label) + "  " + value
		if i == s.focus {
			line = marker + term.Bold(label) + "  " + term.Brand(value)
		}
		fieldRows[i] = len(lines)
		lines = append(lines, line)
	}
	lines = append(lines, "")
	if s.setupNotice != "" {
		lines = append(lines, "  "+term.YellowBright(s.setupNotice))
	}
	hint := "tab/↑↓ move · enter next / connect · backspace edit · esc cancel"
	if s.profile == nil {
		hint = "tab/↑↓ move · enter next / connect · backspace edit · esc quit"
	}
	lines = append(lines, "  "+term.Dim(hint))

	curRow := fieldRows[s.focus]
	f := s.fields[s.focus]
	display := f.value
	if f.secret {
		display = strings.Repeat("•", len([]rune(f.value)))
	}
	// Marker (2 cells) + padded label (12 cells) + gap (2 cells) + value cells.
	curCol := 2 + 12 + 2 + term.DisplayWidth(display)
	s.scr.Render(lines, curRow, curCol)
}

func (s *tuiState) renderDashboard() {
	w := s.scr.W
	if w <= 0 {
		w = 80
	}
	h := s.scr.H
	if h <= 0 {
		h = 24
	}
	kv := func(label, value string) string {
		return "  " + term.Dim(fmt.Sprintf("%-12s", label)) + " " + value
	}

	stateWord := term.Dim("stopped")
	if s.starting {
		stateWord = term.YellowBright("starting")
	} else if s.report.Running {
		stateWord = term.Green("running")
	} else if s.report.Connection == ConnError {
		stateWord = term.Red("error")
	}

	connWord := term.Dim(s.report.Connection)
	if s.report.Connection == "" {
		connWord = term.Dim("stopped")
	} else if s.report.Running {
		switch s.report.Connection {
		case ConnConnected:
			connWord = term.GreenBold("connected")
		case ConnReconnecting, ConnStarting:
			connWord = term.YellowBright(s.report.Connection)
		default:
			connWord = term.Dim(s.report.Connection)
		}
	}
	if s.starting && !s.report.Running {
		connWord = term.YellowBright("starting")
	}

	workerValue := stateWord
	if s.report.Running && s.report.PID > 0 {
		workerValue += term.Dim(fmt.Sprintf(" · pid %d", s.report.PID))
		if s.report.Started != "" {
			workerValue += term.Dim(" · since " + shortTimeString(s.report.Started))
		}
	}
	if s.report.Reconnects > 0 {
		connWord += term.Dim(fmt.Sprintf(" · %d reconnect(s)", s.report.Reconnects))
	}

	lines := []string{
		term.BrandBold("niq-workspace") + " " + term.Dim(s.version) + "  " + term.Dim("remote workspace worker"),
		"",
		"  " + term.Bold("[worker]"),
		kv("state", workerValue),
		kv("connection", connWord),
	}
	if s.report.BusURL != "" {
		lines = append(lines, kv("bus", s.report.BusURL))
	}
	if s.report.WorkerID != "" {
		lines = append(lines, kv("worker id", s.report.WorkerID))
	}
	if s.report.StateDir != "" {
		lines = append(lines, kv("state dir", term.Dim(shortenPath(s.report.StateDir, w-16))))
	}
	if s.report.LastError != "" {
		lines = append(lines, kv("last error", term.Red(s.report.LastError)))
	}
	lines = append(lines, "")
	lines = append(lines, "  "+term.Bold("[workspace]"))
	mode := s.report.Mode
	if mode == "" {
		mode = "readwrite"
	}
	lines = append(lines, kv("mode", mode))
	approver := s.report.Approver
	if approver == "" {
		approver = "—"
	}
	lines = append(lines, kv("approver", approver))
	if len(s.report.Mounts) == 0 {
		lines = append(lines, kv("mounts", term.Dim("(none)")))
	} else {
		for i, m := range s.report.Mounts {
			if i == 0 {
				lines = append(lines, kv("mounts", m))
			} else {
				lines = append(lines, "               "+m)
			}
		}
	}

	noticeLine := ""
	if s.notice != "" {
		if s.noticeOK {
			noticeLine = "  " + term.Green(oneLine(s.notice))
		} else {
			noticeLine = "  " + term.Red(oneLine(s.notice))
		}
	}
	footer := []string{}
	if noticeLine != "" {
		footer = append(footer, noticeLine)
	}
	var hint string
	if s.report.Running {
		hint = "q detach (worker keeps running) · r restart · s stop · c configure"
	} else if s.starting {
		hint = "starting… · q detach · c configure"
	} else {
		hint = "r start · c configure · q quit"
	}
	footer = append(footer, "", "  "+term.Dim(hint))

	lines = append(lines, "")
	lines = append(lines, "  "+term.Bold("[log]"))
	logRoom := h - len(lines) - len(footer)
	if logRoom < 0 {
		logRoom = 0
	}
	if len(s.logs) == 0 {
		if logRoom > 0 {
			lines = append(lines, "    "+term.Dim("(no log yet)"))
		}
	} else {
		start := len(s.logs) - logRoom
		if start < 0 {
			start = 0
		}
		for _, ln := range s.logs[start:] {
			lines = append(lines, "    "+term.Dim(ln))
		}
	}
	lines = append(lines, footer...)
	s.scr.Render(lines, -1, 0)
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " · ")
	return strings.TrimSpace(s)
}

func shortenPath(p string, max int) string {
	if max <= 0 || term.DisplayWidth(p) <= max {
		return p
	}
	if home, err := os.UserHomeDir(); err == nil && strings.HasPrefix(p, home) {
		p = "~" + strings.TrimPrefix(p, home)
	}
	if term.DisplayWidth(p) <= max {
		return p
	}
	// Keep the tail (the useful part) and prefix an ellipsis. Work on runes so
	// slicing never splits a UTF-8 path.
	runes := []rune(p)
	if max <= 2 || len(runes) <= 2 {
		return term.TruncateCells(p, max)
	}
	tail := string(runes[len(runes)-max:])
	return "…" + term.TruncateCells(tail, max-2)
}

func shortTimeString(rfc string) string {
	if t, err := time.Parse(time.RFC3339, rfc); err == nil {
		return t.Format("2006-01-02 15:04:05")
	}
	return rfc
}
