package nginx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/httpserver"
	"github.com/thinker0/aurproxy-go/internal/lifecycle"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

func newTestBackend(t *testing.T, cfg *config.ProxyConfig, group *stubGroup) *Backend {
	t.Helper()
	b, err := NewBackend(cfg, []ServerBinding{{
		Config: cfg.Servers[0],
		Slug:   "srv",
		UseSSL: len(cfg.Servers[0].Ports) > 0 && cfg.Servers[0].Ports[0].UseSSL,
		Routes: []RouteBinding{{
			Config: cfg.Servers[0].Routes[0],
			Group:  group,
		}},
	}}, metrics.NewWithLabels("h", "e", "d", false), nil, nil)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	return b
}

func TestDefaultPreSwapValidationPreservesExistingConfig(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "nginx.conf")
	pidPath := filepath.Join(dir, "nginx.pid")
	if err := os.WriteFile(dest, []byte("known-good-config"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pidPath, []byte("4242\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// ValidateCommand intentionally empty: live reload must still validate before swap.
	cfg := &config.ProxyConfig{
		ConfigurationFile: dest,
		NginxPIDPath:      pidPath,
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"app.example.com"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	b := newTestBackend(t, cfg, &stubGroup{slug: "rt"})

	var validatedPath string
	var killed bool
	b.validateFn = func(_ context.Context, tmpPath string) error {
		validatedPath = tmpPath
		return errors.New("nginx: configuration file test failed")
	}
	b.killFn = func(int, syscall.Signal) error {
		killed = true
		return nil
	}

	if _, err := b.Update(context.Background(), true); err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("expected validation error, got %v", err)
	}
	if validatedPath == "" {
		t.Fatalf("expected default pre-swap validation to run when validate_command is empty")
	}
	if _, err := os.Stat(validatedPath); !os.IsNotExist(err) {
		t.Fatalf("expected candidate temp file %s to be cleaned up", validatedPath)
	}
	if killed {
		t.Fatalf("must not send SIGHUP when pre-swap validation fails")
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "known-good-config" {
		t.Fatalf("existing config was overwritten on validation failure: got %q", string(got))
	}
}

func TestReadinessDistinguishesUnreadyNewInstanceFromRejectedCandidate(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "nginx.conf")
	pidPath := filepath.Join(dir, "nginx.pid")
	if err := os.WriteFile(pidPath, []byte("4242\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var probeStatus atomic.Int32
	probeStatus.Store(http.StatusServiceUnavailable)
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(probeStatus.Load()))
	}))
	defer probeSrv.Close()

	cfg := &config.ProxyConfig{
		ConfigurationFile: dest,
		NginxPIDPath:      pidPath,
		ReadinessURL:      probeSrv.URL,
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"app.example.com"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	group := &stubGroup{
		slug: "rt",
		endpoints: []config.ProxyEndpoint{{
			Host:   "10.0.0.1",
			Port:   8080,
			Weight: 10000,
			Audit:  config.AuditItem{Name: "audit", Value: "ok"},
		}},
	}
	b := newTestBackend(t, cfg, group)

	lc := lifecycle.NewManager(nil)
	lc.RegisterHealthCheck(b.CheckHealth)
	handler := httpserver.NewHandler(lc, nil, httpserver.Options{})

	getHealth := func() string {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
		return rec.Body.String()
	}

	// 1. Fresh instance before any apply must NOT report OK.
	if body := getHealth(); body == "OK" || !strings.Contains(body, "not yet applied") {
		t.Fatalf("fresh instance must not be ready, got /health=%q", body)
	}

	// 2. Validation fails on initial apply -> still NOT ready.
	var failValidate atomic.Bool
	failValidate.Store(true)
	b.validateFn = func(context.Context, string) error {
		if failValidate.Load() {
			return errors.New("syntax error")
		}
		return nil
	}
	b.killFn = func(int, syscall.Signal) error { return nil }

	if _, err := b.Update(context.Background(), true); err == nil {
		t.Fatalf("expected initial validation failure")
	}
	if body := getHealth(); body == "OK" || !strings.Contains(body, "syntax error") {
		t.Fatalf("instance with failed initial apply must not be ready, got /health=%q", body)
	}

	// 3. Validation + SIGHUP succeed, but readiness probe returns 503 -> still NOT ready.
	failValidate.Store(false)
	if _, err := b.Update(context.Background(), true); err == nil || !strings.Contains(err.Error(), "readiness probe") {
		t.Fatalf("expected readiness probe failure, got %v", err)
	}
	if body := getHealth(); body == "OK" {
		t.Fatalf("instance with failing readiness probe must not report OK, got %q", body)
	}

	// 4. Readiness probe now returns 200 -> retry succeeds and instance becomes ready (OK).
	probeStatus.Store(http.StatusOK)
	if _, err := b.Update(context.Background(), true); err != nil {
		t.Fatalf("expected initial apply + probe to succeed, got %v", err)
	}
	if body := getHealth(); body != "OK" {
		t.Fatalf("expected /health=OK after successful apply+probe, got %q", body)
	}
	goodConf, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}

	// 5. Subsequent candidate update fails nginx -t -> rejected before swap, active config preserved, /health stays OK.
	group.endpoints = []config.ProxyEndpoint{{
		Host:   "10.0.0.2",
		Port:   8080,
		Weight: 10000,
		Audit:  config.AuditItem{Name: "audit", Value: "candidate"},
	}}
	failValidate.Store(true)
	var killedOnBadCandidate bool
	b.killFn = func(int, syscall.Signal) error {
		killedOnBadCandidate = true
		return nil
	}
	if _, err := b.Update(context.Background(), true); err == nil {
		t.Fatalf("expected candidate validation failure")
	}
	if killedOnBadCandidate {
		t.Fatalf("must not reload nginx when candidate validation fails")
	}
	afterReject, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterReject) != string(goodConf) {
		t.Fatalf("active config changed after rejected candidate")
	}
	if body := getHealth(); body != "OK" {
		t.Fatalf("already-ready instance must stay OK when bad candidate is rejected before swap, got %q", body)
	}
}

func TestInitialLiveUpdateRunsEvenWhenSetupAlreadyWroteIdenticalConfig(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "nginx.conf")
	pidPath := filepath.Join(dir, "nginx.pid")
	if err := os.WriteFile(pidPath, []byte("4242\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.ProxyConfig{
		ConfigurationFile: dest,
		NginxPIDPath:      pidPath,
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"setup.example.com"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	b := newTestBackend(t, cfg, &stubGroup{slug: "rt"})
	b.validateFn = func(context.Context, string) error { return nil }
	var kills int
	b.killFn = func(int, syscall.Signal) error {
		kills++
		return nil
	}

	// Simulate --setup writing nginx.conf beforehand.
	if _, err := b.Update(context.Background(), false); err != nil {
		t.Fatalf("setup update failed: %v", err)
	}
	if ok, _ := b.CheckHealth(context.Background()); ok {
		t.Fatalf("--setup write alone must not mark live instance ready")
	}

	// First live update with identical rendered content must still validate + reload + mark ready.
	if changed, err := b.Update(context.Background(), true); err != nil || !changed {
		t.Fatalf("expected initial live update to apply, got changed=%v err=%v", changed, err)
	}
	if kills != 1 {
		t.Fatalf("expected 1 SIGHUP on initial live apply, got %d", kills)
	}
	if ok, msg := b.CheckHealth(context.Background()); !ok {
		t.Fatalf("expected ready after initial live apply, got %q", msg)
	}
}

func TestTemplateSSLECDHCurveAndProxyPassPath(t *testing.T) {
	cfg := &config.ProxyConfig{
		Context: map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"tls.example.com"},
			Ports: []config.Port{{Port: "443", UseSSL: true}},
			Context: map[string]any{
				"ssl_protocols":  "TLSv1.2 TLSv1.3",
				"ssl_ecdh_curve": "X25519MLKEM768:X25519:prime256v1",
			},
			Routes: []config.RouteConfig{{
				Locations:     []string{"/api"},
				ProxyPassPath: "/v1",
				Sources:       []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	b := newTestBackend(t, cfg, &stubGroup{
		slug: "rt",
		endpoints: []config.ProxyEndpoint{{
			Host:   "10.0.0.5",
			Port:   8443,
			Weight: 10000,
			Audit:  config.AuditItem{Name: "audit", Value: "ok"},
		}},
	})
	conf, err := b.Render()
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	if !strings.Contains(conf, "ssl_ecdh_curve              X25519MLKEM768:X25519:prime256v1;") {
		t.Fatalf("expected ssl_ecdh_curve directive in rendered config:\n%s", conf)
	}
	if !strings.Contains(conf, "proxy_pass http://srvrt/v1;") {
		t.Fatalf("expected proxy_pass_path /v1 in rendered config:\n%s", conf)
	}
}

func TestJinja2TemplateGivesClearDiagnostic(t *testing.T) {
	dir := t.TempDir()
	jinjaPath := filepath.Join(dir, "legacy.template")
	if err := os.WriteFile(jinjaPath, []byte("worker_processes {{ context.worker_processes }};\n{% if true %}{% endif %}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := NewRenderer()
	if err != nil {
		t.Fatal(err)
	}
	err = r.ValidateTemplate(jinjaPath)
	if err == nil || !strings.Contains(err.Error(), "Jinja2") {
		t.Fatalf("expected clear Jinja2 diagnostic error, got %v", err)
	}
}
