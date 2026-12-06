package nginx

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

const (
	DefaultConfigDest      = "/etc/aurproxy/nginx/nginx.conf"
	DefaultNginxPIDPath    = "/var/run/nginx.pid"
	DefaultValidateCommand = "nginx -t -c {file}"
	maxPIDFileBytes        = 64
	readinessProbeTimeout  = 5 * time.Second
)

// EndpointGroup abstracts a SourceGroupManager so the Nginx backend stays decoupled.
type EndpointGroup interface {
	Slug() string
	Endpoints() []config.ProxyEndpoint
	Start(ctx context.Context, weightAdjustmentStart *time.Time) error
	Stop()
}

// RouteBinding pairs static route config with its runtime EndpointGroup.
type RouteBinding struct {
	Config config.RouteConfig
	Group  EndpointGroup
}

// StreamBinding pairs static stream config with its runtime EndpointGroup.
type StreamBinding struct {
	Group EndpointGroup
}

// ServerBinding pairs static server config with its runtime routes or streams.
type ServerBinding struct {
	Config  config.ServerConfig
	Slug    string
	UseSSL  bool
	Routes  []RouteBinding
	Streams []StreamBinding
}

// Backend implements the Nginx configuration renderer and reloader.
type Backend struct {
	cfg             *config.ProxyConfig
	servers         []ServerBinding
	renderer        *Renderer
	metrics         *metrics.Metrics
	scraper         *StatsScraper
	signalUpdateFn  func()
	logger           *slog.Logger
	killFn           func(pid int, sig syscall.Signal) error
	validateFn       func(ctx context.Context, tmpPath string) error
	readinessProbeFn func(ctx context.Context) error
	readinessClient  *http.Client
	configDest       string
	templatePath     string
	nginxPIDPath     string
	validateCommand  string
	validateExplicit bool
	validateDisabled bool
	readinessURL     string

	startMu          sync.Mutex
	started          bool
	updateMu         sync.Mutex
	lastReloadFailed bool

	healthMu       sync.RWMutex
	initialApplied bool
	lastApplyErr   error
}

// NewBackend creates a new Nginx Backend and eagerly validates the template file.
func NewBackend(
	cfg *config.ProxyConfig,
	servers []ServerBinding,
	m *metrics.Metrics,
	signalUpdateFn func(),
	logger *slog.Logger,
) (*Backend, error) {
	if logger == nil {
		logger = slog.Default()
	}
	renderer, err := NewRenderer()
	if err != nil {
		return nil, err
	}
	if err := renderer.ValidateTemplate(cfg.TemplateFile); err != nil {
		return nil, err
	}
	configDest := cfg.ConfigurationFile
	if configDest == "" {
		configDest = DefaultConfigDest
	}
	nginxPIDPath := cfg.NginxPIDPath
	if nginxPIDPath == "" {
		nginxPIDPath = DefaultNginxPIDPath
	}
	var scraper *StatsScraper
	if cfg.StatsPort > 0 && m != nil {
		scraper = NewStatsScraper(cfg.StatsPort, m, logger)
	}
	rawValidate := strings.TrimSpace(cfg.ValidateCommand)
	validateDisabled := isValidateDisabled(rawValidate)
	validateExplicit := rawValidate != "" && !validateDisabled
	validateCmd := rawValidate
	if !validateDisabled && !validateExplicit {
		validateCmd = defaultValidateCommand(exec.LookPath)
	}

	b := &Backend{
		cfg:              cfg,
		servers:          servers,
		renderer:         renderer,
		metrics:          m,
		scraper:          scraper,
		signalUpdateFn:   signalUpdateFn,
		logger:           logger,
		killFn:           syscall.Kill,
		configDest:       configDest,
		templatePath:     cfg.TemplateFile,
		nginxPIDPath:     nginxPIDPath,
		validateCommand:  validateCmd,
		validateExplicit: validateExplicit,
		validateDisabled: validateDisabled,
		readinessURL:     strings.TrimSpace(cfg.ReadinessURL),
	}
	b.validateFn = b.runValidate
	if b.readinessURL != "" {
		b.readinessClient = &http.Client{
			Timeout: readinessProbeTimeout,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		}
		b.readinessProbeFn = b.runReadinessProbe
	}
	return b, nil
}

// StartDiscovery starts all underlying source groups, rolling back cleanly on partial failure
// so a subsequent call can retry.
func (b *Backend) StartDiscovery(ctx context.Context, weightAdjustmentStart *time.Time) error {
	b.startMu.Lock()
	defer b.startMu.Unlock()
	if b.started {
		return nil
	}

	var startedGroups []EndpointGroup
	rollback := func() {
		for i := len(startedGroups) - 1; i >= 0; i-- {
			startedGroups[i].Stop()
		}
	}

	for _, srv := range b.servers {
		for _, r := range srv.Routes {
			if err := r.Group.Start(ctx, weightAdjustmentStart); err != nil {
				rollback()
				return err
			}
			startedGroups = append(startedGroups, r.Group)
		}
		for _, st := range srv.Streams {
			if err := st.Group.Start(ctx, weightAdjustmentStart); err != nil {
				rollback()
				return err
			}
			startedGroups = append(startedGroups, st.Group)
		}
	}
	b.started = true
	return nil
}

// StopDiscovery stops all underlying source groups while holding startMu to prevent
// concurrent StartDiscovery/StopDiscovery interleaving.
func (b *Backend) StopDiscovery() {
	b.startMu.Lock()
	defer b.startMu.Unlock()
	b.started = false

	for _, srv := range b.servers {
		for _, r := range srv.Routes {
			r.Group.Stop()
		}
		for _, st := range srv.Streams {
			st.Group.Stop()
		}
	}
}

// PublishMetrics scrapes Nginx stub_status if stats_port is configured.
func (b *Backend) PublishMetrics(ctx context.Context) {
	if b.scraper != nil {
		_ = b.scraper.Publish(ctx)
	}
}

// Render builds TemplateData from current endpoints and renders nginx.conf.
func (b *Backend) Render() (string, error) {
	data, err := b.buildTemplateData()
	if err != nil {
		return "", err
	}
	return b.renderer.Render(b.templatePath, data)
}

func (b *Backend) buildTemplateData() (TemplateData, error) {
	data := TemplateData{
		Context:      b.cfg.Context,
		StatsPort:    b.cfg.StatsPort,
		NginxPIDPath: b.nginxPIDPath,
	}
	if data.Context == nil {
		data.Context = map[string]any{}
	}

	for _, srv := range b.servers {
		sv := ServerView{
			Slug:             srv.Slug,
			Hosts:            srv.Config.Hosts,
			Ports:            srv.Config.Ports,
			UseSSL:           srv.UseSSL,
			HealthcheckRoute: srv.Config.HealthcheckRoute,
			Context:          srv.Config.Context,
		}
		if sv.Context == nil {
			sv.Context = map[string]any{}
		}

		if len(srv.Routes) > 0 && len(srv.Streams) == 0 {
			for _, rb := range srv.Routes {
				protocol := "http://"
				if rb.Config.UseHTTPS {
					protocol = "https://"
				}
				emptyCode := 503
				if rb.Config.EmptyEndpointStatusCode != nil {
					emptyCode = *rb.Config.EmptyEndpointStatusCode
				}
				rctx := rb.Config.Context
				if rctx == nil {
					rctx = map[string]any{}
				}
				routePath := rb.Config.RoutePath
				if routePath == "" {
					routePath = rb.Config.ProxyPassPath
				}
				if routePath == "" {
					routePath = config.ToString(rctx["proxy_pass_path"])
				}
				sv.Routes = append(sv.Routes, RouteView{
					Slug:                    rb.Group.Slug(),
					Locations:               rb.Config.Locations,
					Protocol:                protocol,
					RoutePath:               routePath,
					EmptyEndpointStatusCode: emptyCode,
					Context:                 rctx,
					Endpoints:               rb.Group.Endpoints(),
				})
			}
			data.HTTPServers = append(data.HTTPServers, sv)
		} else if len(srv.Streams) > 0 && len(srv.Routes) == 0 {
			for _, sb := range srv.Streams {
				sv.Streams = append(sv.Streams, StreamView{
					Slug:      sb.Group.Slug(),
					Endpoints: sb.Group.Endpoints(),
				})
			}
			data.StreamServers = append(data.StreamServers, sv)
		} else {
			return TemplateData{}, errors.New("invalid configuration: ProxyServer can have routes or streams but not both")
		}
	}
	return data, nil
}

// Update renders nginx.conf, atomically replaces the file if changed, and sends SIGHUP if restartProxy is true.
// Returns (true, nil) if a config change or reload occurred, (false, nil) on no-op.
func (b *Backend) Update(ctx context.Context, restartProxy bool) (bool, error) {
	b.updateMu.Lock()
	defer b.updateMu.Unlock()

	rendered, err := b.Render()
	if err != nil {
		b.recordUpdateFailure("render_error")
		b.setApplyError(err)
		if b.signalUpdateFn != nil {
			b.signalUpdateFn()
		}
		return true, err
	}

	if !b.shouldUpdateConfig(rendered) && !b.lastReloadFailed && (!restartProxy || b.isInitialApplied()) {
		b.logger.Debug("no nginx configuration update required")
		return false, nil
	}

	if err := b.applyConfig(ctx, rendered, restartProxy); err != nil {
		b.setApplyError(err)
		if b.signalUpdateFn != nil {
			b.logger.Info("failed to update nginx config; rescheduling")
			b.signalUpdateFn()
		}
		return true, err
	}
	return true, nil
}

// CheckHealth reports whether the initial Nginx configuration has been successfully
// validated and applied. Once ready, subsequent candidate rejections before swap
// preserve the active configuration and do not mark the running instance unhealthy.
func (b *Backend) CheckHealth(_ context.Context) (bool, string) {
	b.healthMu.RLock()
	applied := b.initialApplied
	lastErr := b.lastApplyErr
	b.healthMu.RUnlock()
	if !applied {
		if lastErr != nil {
			return false, fmt.Sprintf("nginx initial configuration not applied: %v", lastErr)
		}
		return false, "nginx initial configuration not yet applied"
	}
	return true, "OK"
}

func (b *Backend) isInitialApplied() bool {
	b.healthMu.RLock()
	defer b.healthMu.RUnlock()
	return b.initialApplied
}

func (b *Backend) markApplied() {
	b.healthMu.Lock()
	b.initialApplied = true
	b.lastApplyErr = nil
	b.healthMu.Unlock()
}

func (b *Backend) setApplyError(err error) {
	b.healthMu.Lock()
	b.lastApplyErr = err
	b.healthMu.Unlock()
}

func (b *Backend) shouldUpdateConfig(newContent string) bool {
	existing, err := os.ReadFile(b.configDest)
	if err != nil {
		return true
	}
	return string(existing) != newContent
}

func (b *Backend) applyConfig(ctx context.Context, newContent string, restartProxy bool) error {
	dir := filepath.Dir(b.configDest)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		b.recordUpdateFailure("mkdir_error")
		return fmt.Errorf("failed to create config dir %s: %w", dir, err)
	}

	tmpPath, err := writeTempFile(dir, ".aurproxy-nginx-*.tmp", []byte(newContent), 0o644)
	if err != nil {
		b.recordUpdateFailure("write_error")
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	// Pre-swap validation:
	// - Always runs when validate_command is explicitly configured.
	// - Runs by default (nginx -t -c {file}) on live reloads unless disabled via "off"/"none"/"false".
	shouldValidate := !b.validateDisabled && b.validateFn != nil && (b.validateExplicit || restartProxy)
	if shouldValidate {
		if err := b.validateFn(ctx, tmpPath); err != nil {
			b.recordUpdateFailure("validate_error")
			return fmt.Errorf("nginx config validation failed: %w", err)
		}
	}

	// Atomically back up existing file to <dest>.1 (does not follow symlinks).
	backupPath := b.configDest + ".1"
	hasBackup := false
	if existing, err := os.ReadFile(b.configDest); err == nil {
		if bTmp, bErr := writeTempFile(dir, ".aurproxy-backup-*.tmp", existing, 0o644); bErr != nil {
			b.logger.Warn("failed to create backup temp file", "error", bErr)
		} else if rErr := os.Rename(bTmp, backupPath); rErr != nil {
			_ = os.Remove(bTmp)
			b.logger.Warn("failed to atomically replace backup file", "backup", backupPath, "error", rErr)
		} else {
			hasBackup = true
		}
	}

	b.logger.Info("writing new nginx configuration", "path", b.configDest)
	if err := os.Rename(tmpPath, b.configDest); err != nil {
		b.recordUpdateFailure("rename_error")
		return fmt.Errorf("failed to rename temp config to %s: %w", b.configDest, err)
	}
	cleanupTmp = false

	if restartProxy {
		if err := b.Restart(); err != nil {
			b.lastReloadFailed = true
			b.recordUpdateFailure(classifySignalError(err))
			if hasBackup {
				b.revert(backupPath)
			}
			return err
		}
		if b.readinessProbeFn != nil {
			if err := b.readinessProbeFn(ctx); err != nil {
				b.lastReloadFailed = true
				b.recordUpdateFailure("readiness_probe_error")
				return fmt.Errorf("nginx readiness probe failed: %w", err)
			}
		}
		b.lastReloadFailed = false
		b.markApplied()
		if b.metrics != nil {
			b.metrics.UpdateSucceeded.Inc()
		}
	}
	return nil
}

func writeTempFile(dir, pattern string, content []byte, perm os.FileMode) (string, error) {
	tmpFile, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(content); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("failed to write temp file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("failed to sync temp file: %w", err)
	}
	if err := tmpFile.Chmod(perm); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("failed to chmod temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("failed to close temp file: %w", err)
	}
	return tmpPath, nil
}

func isValidateDisabled(cmd string) bool {
	switch strings.ToLower(strings.TrimSpace(cmd)) {
	case "off", "none", "false", "disabled":
		return true
	default:
		return false
	}
}

func defaultValidateCommand(lookPath func(string) (string, error)) string {
	if lookPath != nil {
		if p, err := lookPath("nginx"); err == nil && p != "" {
			return fmt.Sprintf("%q -t -c {file}", p)
		}
	}
	for _, candidate := range []string{"/usr/sbin/nginx", "/usr/local/sbin/nginx", "/usr/bin/nginx"} {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return fmt.Sprintf("%q -t -c {file}", candidate)
		}
	}
	return DefaultValidateCommand
}

func (b *Backend) runReadinessProbe(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, readinessProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, b.readinessURL, nil)
	if err != nil {
		return fmt.Errorf("invalid readiness probe request: %w", err)
	}
	resp, err := b.readinessClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("readiness probe %s returned HTTP %d", b.readinessURL, resp.StatusCode)
	}
	return nil
}

func (b *Backend) runValidate(ctx context.Context, tmpPath string) error {
	rawParts, err := splitCommandArgs(b.validateCommand)
	if err != nil {
		return fmt.Errorf("invalid validate_command syntax: %w", err)
	}
	if len(rawParts) == 0 {
		return nil
	}
	// Security: prevent arbitrary binary execution via validate_command.
	bin := rawParts[0]
	if strings.Contains(bin, "{file}") || filepath.Base(bin) != "nginx" {
		return fmt.Errorf("validate_command binary must be nginx (got %q)", bin)
	}
	args := make([]string, len(rawParts)-1)
	for i, p := range rawParts[1:] {
		args[i] = strings.ReplaceAll(p, "{file}", tmpPath)
	}
	valCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(valCtx, bin, args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

// splitCommandArgs splits a command string supporting single/double quotes without shell invocation.
func splitCommandArgs(cmd string) ([]string, error) {
	var args []string
	var cur strings.Builder
	var quote rune
	inToken := false

	for _, r := range cmd {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inToken = true
		case r == ' ' || r == '\t':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteRune(r)
			inToken = true
		}
	}
	if quote != 0 {
		return nil, errors.New("unterminated quote")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}

func (b *Backend) revert(backupPath string) {
	b.logger.Warn("reverting nginx configuration", "backup", backupPath)
	if err := os.Rename(backupPath, b.configDest); err != nil {
		b.logger.Error("failed to revert nginx configuration", "error", err)
		if b.metrics != nil {
			b.metrics.RevertFailed.WithLabelValues("rename_error").Inc()
		}
		return
	}
	if b.metrics != nil {
		b.metrics.RevertSucceeded.Inc()
	}
}

// Restart reads nginx_pid_path (capped at 64 bytes) and delivers SIGHUP via syscall.Kill.
func (b *Backend) Restart() error {
	f, err := os.Open(b.nginxPIDPath)
	if err != nil {
		b.logger.Error("nginx PID file read failed", "path", b.nginxPIDPath, "error", err)
		return fmt.Errorf("nginx pid file read failed: %w", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxPIDFileBytes))
	_ = f.Close()
	if readErr != nil {
		b.logger.Error("nginx PID file read failed", "path", b.nginxPIDPath, "error", readErr)
		return fmt.Errorf("nginx pid file read failed: %w", readErr)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 {
		b.logger.Error("nginx PID file contains invalid PID", "path", b.nginxPIDPath)
		return fmt.Errorf("invalid nginx pid in %s", b.nginxPIDPath)
	}
	if err := b.killFn(pid, syscall.SIGHUP); err != nil {
		b.logger.Error("failed to send SIGHUP to nginx", "pid", pid, "error", err)
		return fmt.Errorf("failed to send SIGHUP to pid %d: %w", pid, err)
	}
	b.logger.Info("sent SIGHUP to nginx successfully", "pid", pid)
	return nil
}

func (b *Backend) recordUpdateFailure(errType string) {
	if b.metrics != nil {
		b.metrics.UpdateFailed.WithLabelValues(errType).Inc()
	}
}

func classifySignalError(err error) string {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return "pid_not_found"
	case errors.Is(err, syscall.ESRCH):
		return "process_not_found"
	case errors.Is(err, syscall.EPERM):
		return "permission_denied"
	default:
		return "reload_error"
	}
}
