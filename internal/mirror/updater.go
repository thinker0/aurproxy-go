package mirror

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/template"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/source"
)

//go:embed templates/mirror.sh.tmpl
var defaultMirrorTemplate string

//go:embed templates/replay.sh.tmpl
var defaultReplayTemplate string

const (
	DefaultGorPath            = "/opt/go/bin/gor"
	DefaultCommandPath        = "/etc/aurproxy/gor/dynamic.sh"
	DefaultPIDPath            = "/tmp/mirror_pid"
	DefaultMirrorTemplatePath = "./templates/gor/mirror.sh.template"
	AltMirrorTemplatePath     = "templates/gor/mirror.sh.template"
	DefaultReplayTemplatePath = "./templates/gor/replay.sh.template"
	AltReplayTemplatePath     = "templates/gor/replay.sh.template"
	FallbackMessage           = "No mirror source endpoints found."
	maxPIDFileBytes           = 64
)

const fallbackCommandTemplate = `#!/bin/sh
echo $$ > {{ .PIDPath }} && exec sh -c 'while true; do printf "%s\n" "{{ .FallbackMsg }}"; sleep 10; done'
`

// Options configures a MirrorUpdater.
type Options struct {
	Source             source.Source
	Ports              []int
	MaxQPS             int
	MaxUpdateFrequency time.Duration
	TemplatePath       string
	PIDPath            string
	GorPath            string
	CommandPath        string
	Metrics            *metrics.Metrics
	Logger             *slog.Logger
}

// ParsePorts parses a comma-separated list of TCP ports (1..65535), e.g. "8080,8081".
func ParsePorts(raw string) ([]int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("mirror ports required")
	}
	parts := strings.Split(trimmed, ",")
	ports := make([]int, 0, len(parts))
	for _, p := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || n < 1 || n > 65535 {
			return nil, fmt.Errorf("invalid mirror port %q: must be integer 1..65535", p)
		}
		ports = append(ports, n)
	}
	return ports, nil
}

// Updater manages traffic mirroring/replay launch scripts (gor) based on discovered endpoints.
type Updater struct {
	source             source.Source
	ports              []int
	maxQPS             int
	maxUpdateFrequency time.Duration
	template           *template.Template
	fallbackTemplate   *template.Template
	pidPath            string
	gorPath            string
	commandPath        string
	metrics            *metrics.Metrics
	logger             *slog.Logger

	cmdlineFn func(pid int) (string, error)
	killFn    func(pid int, sig syscall.Signal) error

	lifecycleMu sync.Mutex
	started     bool
	cancel      context.CancelFunc
	wg          sync.WaitGroup

	stateMu     sync.Mutex
	needsUpdate bool
	updating    bool
}

// NewUpdater validates options, compiles the command template, and returns a MirrorUpdater.
func NewUpdater(opts Options) (*Updater, error) {
	if opts.Source == nil {
		return nil, fmt.Errorf("mirror source required")
	}
	if len(opts.Ports) == 0 {
		return nil, fmt.Errorf("mirror ports required")
	}
	if opts.MaxQPS < 0 {
		return nil, fmt.Errorf("mirror max_qps must be >= 0")
	}
	if opts.MaxUpdateFrequency <= 0 {
		opts.MaxUpdateFrequency = 15 * time.Second
	}
	if opts.PIDPath == "" {
		opts.PIDPath = DefaultPIDPath
	}
	if opts.GorPath == "" {
		opts.GorPath = DefaultGorPath
	}
	if opts.CommandPath == "" {
		opts.CommandPath = DefaultCommandPath
	}
	if err := validateShellPath("pid_path", opts.PIDPath); err != nil {
		return nil, err
	}
	if err := validateShellPath("gor_path", opts.GorPath); err != nil {
		return nil, err
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	tmpl, err := loadCommandTemplate(opts.TemplatePath)
	if err != nil {
		return nil, err
	}
	fbTmpl, err := template.New("fallback").Parse(fallbackCommandTemplate)
	if err != nil {
		return nil, fmt.Errorf("failed to parse fallback mirror template: %w", err)
	}

	u := &Updater{
		source:             opts.Source,
		ports:              append([]int(nil), opts.Ports...),
		maxQPS:             opts.MaxQPS,
		maxUpdateFrequency: opts.MaxUpdateFrequency,
		template:           tmpl,
		fallbackTemplate:   fbTmpl,
		pidPath:            opts.PIDPath,
		gorPath:            opts.GorPath,
		commandPath:        opts.CommandPath,
		metrics:            opts.Metrics,
		logger:             opts.Logger,
		cmdlineFn:          readProcessCmdline,
		killFn:             syscall.Kill,
		needsUpdate:        true,
	}

	opts.Source.RegisterOnAdd(func(source.Source, config.SourceEndpoint) { u.SignalUpdate() })
	opts.Source.RegisterOnRemove(func(source.Source, config.SourceEndpoint) { u.SignalUpdate() })
	return u, nil
}

// SignalUpdate marks mirror configuration dirty for the next update cycle.
func (u *Updater) SignalUpdate() {
	u.stateMu.Lock()
	u.needsUpdate = true
	u.stateMu.Unlock()
}

// Setup runs a single discovery pass and renders the launch script without killing any process
// or starting a periodic loop.
func (u *Updater) Setup(ctx context.Context) error {
	u.lifecycleMu.Lock()
	defer u.lifecycleMu.Unlock()

	if err := u.source.Start(ctx); err != nil {
		return err
	}
	defer u.source.Stop()
	return u.Update(ctx, false)
}

// Start starts the mirror discovery source and launches the periodic update loop.
func (u *Updater) Start(ctx context.Context) error {
	u.lifecycleMu.Lock()
	defer u.lifecycleMu.Unlock()

	if u.started {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	if err := u.source.Start(runCtx); err != nil {
		cancel()
		return err
	}
	u.cancel = cancel
	u.started = true
	u.wg.Add(1)
	go u.loop(runCtx)
	return nil
}

// Stop stops the periodic loop and discovery source cleanly.
func (u *Updater) Stop() {
	u.lifecycleMu.Lock()
	defer u.lifecycleMu.Unlock()

	if !u.started {
		return
	}
	cancel := u.cancel
	u.cancel = nil
	u.started = false
	if cancel != nil {
		cancel()
	}
	u.wg.Wait()
	u.source.Stop()
}

func (u *Updater) loop(ctx context.Context) {
	defer u.wg.Done()
	ticker := time.NewTicker(u.maxUpdateFrequency)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := u.Update(ctx, true); err != nil {
				u.logger.Error("mirror configuration update failed", "error", err)
			}
		}
	}
}

// Update regenerates and atomically replaces the gor launch script if dirty, and optionally
// kills the running gor/fallback process so Aurora restarts it with the new script.
func (u *Updater) Update(_ context.Context, killRunning bool) error {
	if u.metrics != nil {
		u.metrics.MirrorUpdateAttempted.Inc()
	}

	u.stateMu.Lock()
	if !u.needsUpdate || u.updating {
		u.stateMu.Unlock()
		if u.metrics != nil {
			u.metrics.MirrorUpdateSkipped.Inc()
		}
		return nil
	}
	u.needsUpdate = false
	u.updating = true
	u.stateMu.Unlock()

	defer func() {
		u.stateMu.Lock()
		u.updating = false
		u.stateMu.Unlock()
	}()

	cmd, err := u.GenerateCommand()
	if err != nil {
		u.markFailed()
		return err
	}
	if err := u.writeCommand(cmd); err != nil {
		u.markFailed()
		return err
	}
	if killRunning {
		if err := u.killRunning(); err != nil {
			u.markFailed()
			return err
		}
	}
	if u.metrics != nil {
		u.metrics.MirrorUpdateSucceeded.Inc()
	}
	return nil
}

func (u *Updater) markFailed() {
	u.stateMu.Lock()
	u.needsUpdate = true
	u.stateMu.Unlock()
	if u.metrics != nil {
		u.metrics.MirrorUpdateFailed.Inc()
	}
}

// GenerateCommand renders either the gor command or the fallback command when no endpoints exist.
func (u *Updater) GenerateCommand() (string, error) {
	eps := u.source.Endpoints()
	var buf bytes.Buffer
	if len(eps) == 0 {
		if u.metrics != nil {
			u.metrics.MirrorFallbackCommandUsed.Inc()
		}
		err := u.fallbackTemplate.Execute(&buf, map[string]any{
			"FallbackMsg": FallbackMessage,
			"PIDPath":     u.pidPath,
		})
		if err != nil {
			return "", fmt.Errorf("failed to render fallback mirror command: %w", err)
		}
		return buf.String(), nil
	}
	err := u.template.Execute(&buf, map[string]any{
		"GorPath":   u.gorPath,
		"Ports":     u.ports,
		"Endpoints": eps,
		"MaxQPS":    u.maxQPS,
		"PIDPath":   u.pidPath,
	})
	if err != nil {
		return "", fmt.Errorf("failed to render mirror command: %w", err)
	}
	return buf.String(), nil
}

func (u *Updater) writeCommand(command string) error {
	if existing, err := os.ReadFile(u.commandPath); err == nil && string(existing) == command {
		u.logger.Debug("mirror command unchanged", "path", u.commandPath)
		return nil
	}

	dir := filepath.Dir(u.commandPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("failed to create mirror command dir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".aurproxy-gor-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temp mirror command: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(command); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o755); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, u.commandPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to replace mirror command %s: %w", u.commandPath, err)
	}
	u.logger.Info("wrote new mirror command", "path", u.commandPath)
	return nil
}

func (u *Updater) killRunning() error {
	if u.metrics != nil {
		u.metrics.MirrorKillAttempted.Inc()
	}
	pid, err := u.readPID()
	if err != nil {
		if u.metrics != nil {
			u.metrics.MirrorKillFailed.Inc()
		}
		return err
	}
	cmdline, err := u.cmdlineFn(pid)
	if err != nil {
		if u.metrics != nil {
			u.metrics.MirrorKillFailed.Inc()
		}
		return fmt.Errorf("failed to inspect mirror pid %d: %w", pid, err)
	}
	if !strings.Contains(cmdline, u.gorPath) && !strings.Contains(cmdline, FallbackMessage) {
		if u.metrics != nil {
			u.metrics.MirrorKillFailed.Inc()
		}
		return fmt.Errorf("pid %d has unexpected cmdline %q", pid, cmdline)
	}
	if err := u.killFn(pid, syscall.SIGKILL); err != nil {
		if u.metrics != nil {
			u.metrics.MirrorKillFailed.Inc()
		}
		return fmt.Errorf("failed to kill mirror pid %d: %w", pid, err)
	}
	if u.metrics != nil {
		u.metrics.MirrorKillSucceeded.Inc()
	}
	u.logger.Info("killed running mirror process", "pid", pid)
	return nil
}

func (u *Updater) readPID() (int, error) {
	f, err := os.Open(u.pidPath)
	if err != nil {
		return 0, fmt.Errorf("mirror pid file read failed: %w", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxPIDFileBytes))
	_ = f.Close()
	if readErr != nil {
		return 0, fmt.Errorf("mirror pid file read failed: %w", readErr)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 {
		return 0, fmt.Errorf("invalid mirror pid in %s", u.pidPath)
	}
	return pid, nil
}

func loadCommandTemplate(templatePath string) (*template.Template, error) {
	switch templatePath {
	case "", DefaultMirrorTemplatePath, AltMirrorTemplatePath:
		return template.New("mirror").Parse(defaultMirrorTemplate)
	case DefaultReplayTemplatePath, AltReplayTemplatePath:
		return template.New("replay").Parse(defaultReplayTemplate)
	default:
		raw, err := os.ReadFile(templatePath)
		if err != nil {
			return nil, fmt.Errorf("failed to read mirror template %q: %w", templatePath, err)
		}
		return template.New(templatePath).Parse(string(raw))
	}
}

func validateShellPath(field, val string) error {
	if strings.ContainsAny(val, "\r\n\x00;`|&$'\"") {
		return fmt.Errorf("invalid %s: contains forbidden shell characters", field)
	}
	return nil
}

func readProcessCmdline(pid int) (string, error) {
	if data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); err == nil && len(data) > 0 {
		parts := bytes.Split(data, []byte{0})
		words := make([]string, 0, len(parts))
		for _, p := range parts {
			if len(p) > 0 {
				words = append(words, string(p))
			}
		}
		return strings.Join(words, " "), nil
	}
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}
