package nginx

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

type stubGroup struct {
	slug      string
	endpoints []config.ProxyEndpoint
}

func (g *stubGroup) Slug() string                        { return g.slug }
func (g *stubGroup) Endpoints() []config.ProxyEndpoint   { return g.endpoints }
func (g *stubGroup) Start(context.Context, *time.Time) error { return nil }
func (g *stubGroup) Stop()                               {}

func normalizeDirectives(conf string) []string {
	var out []string
	for _, line := range strings.Split(conf, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		// Collapse multiple internal spaces (e.g. "ssl  default_server" vs "ssl default_server")
		// and split concatenated blocks on same line (e.g. "}location /internal {" or "listen 6379;listen 6380;").
		trimmed = strings.ReplaceAll(trimmed, "}location ", "}\nlocation ")
		trimmed = strings.ReplaceAll(trimmed, ";listen ", ";\nlisten ")
		for _, sub := range strings.Split(trimmed, "\n") {
			fields := strings.Fields(strings.TrimSpace(sub))
			if len(fields) > 0 {
				out = append(out, strings.Join(fields, " "))
			}
		}
	}
	return out
}

func TestGoldenParityWithPython(t *testing.T) {
	// Legacy Python template had a duplicate hardcoded `server_names_hash_bucket_size 128;`
	// and omitted `ssl_protocols`; strip those two intentional hardening diffs when comparing.
	stripGotDiffs := func(lines []string) []string {
		var filtered []string
		for _, l := range lines {
			if strings.HasPrefix(l, "ssl_protocols ") {
				continue
			}
			filtered = append(filtered, l)
		}
		return filtered
	}
	stripLegacyWantDiffs := func(lines []string) []string {
		var filtered []string
		droppedDuplicate := false
		for _, l := range lines {
			if l == "server_names_hash_bucket_size 128;" && !droppedDuplicate {
				droppedDuplicate = true
				continue
			}
			filtered = append(filtered, l)
		}
		return filtered
	}
	goldenDir := filepath.Join("..", "..", "..", "testdata", "golden")
	cases := []string{"http_basic", "http_full", "stream_basic"}

	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			rawJSON, err := os.ReadFile(filepath.Join(goldenDir, tc+".json"))
			if err != nil {
				t.Fatalf("read golden json: %v", err)
			}
			wantConf, err := os.ReadFile(filepath.Join(goldenDir, tc+".nginx.conf"))
			if err != nil {
				t.Fatalf("read golden conf: %v", err)
			}

			var cfg config.ProxyConfig
			if err := json.Unmarshal(rawJSON, &cfg); err != nil {
				t.Fatalf("unmarshal golden json: %v", err)
			}

			var servers []ServerBinding
			for _, sc := range cfg.Servers {
				useSSL := false
				for _, p := range sc.Ports {
					if p.UseSSL {
						useSSL = true
					}
				}
				sb := ServerBinding{
					Config: sc,
					Slug:   config.ServerSlug(sc.Hosts, sc.Ports),
					UseSSL: useSSL,
				}
				for _, rc := range sc.Routes {
					var sourceSlugs []string
					var eps []config.ProxyEndpoint
					for _, src := range rc.Sources {
						name := config.ToString(src["name"])
						host := config.ToString(src["host"])
						port, _ := config.ToInt(src["port"])
						sourceSlugs = append(sourceSlugs, name+"__"+host+"__"+config.ToString(port))
						if name != "unstarted-placeholder" {
							eps = append(eps, config.ProxyEndpoint{
								Host:   host,
								Port:   port,
								Weight: 10000,
								Audit:  config.AuditItem{Name: "audit", Value: "Weight adjustment delayed."},
							})
						}
					}
					sb.Routes = append(sb.Routes, RouteBinding{
						Config: rc,
						Group: &stubGroup{
							slug:      config.SourceGroupSlug(sourceSlugs),
							endpoints: eps,
						},
					})
				}
				for _, stc := range sc.Streams {
					var sourceSlugs []string
					var eps []config.ProxyEndpoint
					for _, src := range stc.Sources {
						name := config.ToString(src["name"])
						host := config.ToString(src["host"])
						port, _ := config.ToInt(src["port"])
						sourceSlugs = append(sourceSlugs, name+"__"+host+"__"+config.ToString(port))
						eps = append(eps, config.ProxyEndpoint{
							Host:   host,
							Port:   port,
							Weight: 10000,
							Audit:  config.AuditItem{Name: "audit", Value: "Weight adjustment delayed."},
						})
					}
					sb.Streams = append(sb.Streams, StreamBinding{
						Group: &stubGroup{
							slug:      config.SourceGroupSlug(sourceSlugs),
							endpoints: eps,
						},
					})
				}
				servers = append(servers, sb)
			}

			backend, err := NewBackend(&cfg, servers, nil, nil, nil)
			if err != nil {
				t.Fatalf("NewBackend: %v", err)
			}
			gotConf, err := backend.Render()
			if err != nil {
				t.Fatalf("Render: %v", err)
			}

			gotLines := stripGotDiffs(normalizeDirectives(gotConf))
			wantLines := stripLegacyWantDiffs(normalizeDirectives(string(wantConf)))
			if len(gotLines) != len(wantLines) {
				t.Fatalf("directive count mismatch: got %d, want %d\nGOT:\n%s\nWANT:\n%s",
					len(gotLines), len(wantLines), strings.Join(gotLines, "\n"), strings.Join(wantLines, "\n"))
			}
			for i := range wantLines {
				if gotLines[i] != wantLines[i] {
					t.Fatalf("directive[%d] mismatch:\n got: %q\nwant: %q", i, gotLines[i], wantLines[i])
				}
			}
		})
	}
}

func TestAtomicUpdateAndRevertOnReloadFailure(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "nginx.conf")
	pidPath := filepath.Join(dir, "nginx.pid")
	if err := os.WriteFile(dest, []byte("initial-config"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pidPath, []byte("12345\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.ProxyConfig{
		ConfigurationFile: dest,
		NginxPIDPath:      pidPath,
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"test.local"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	m := metrics.NewWithLabels("h", "e", "d", false)
	var signaled bool
	b, err := NewBackend(cfg, []ServerBinding{{
		Config: cfg.Servers[0],
		Slug:   "srvslug",
		Routes: []RouteBinding{{
			Config: cfg.Servers[0].Routes[0],
			Group:  &stubGroup{slug: "rtslug"},
		}},
	}}, m, func() { signaled = true }, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate SIGHUP failure -> must revert to "initial-config" and reschedule.
	b.validateFn = func(context.Context, string) error { return nil }
	b.killFn = func(pid int, sig syscall.Signal) error {
		return syscall.ESRCH
	}
	if _, err := b.Update(context.Background(), true); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH, got %v", err)
	}
	if !signaled {
		t.Fatalf("expected signalUpdateFn to be called on reload failure")
	}
	afterRevert, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterRevert) != "initial-config" {
		t.Fatalf("expected reverted config, got %q", string(afterRevert))
	}

	// Now succeed on SIGHUP -> config updated and second Update() is a no-op.
	var kills int
	b.killFn = func(pid int, sig syscall.Signal) error {
		if pid != 12345 || sig != syscall.SIGHUP {
			t.Fatalf("unexpected kill(%d, %v)", pid, sig)
		}
		kills++
		return nil
	}
	if changed, err := b.Update(context.Background(), true); err != nil || !changed {
		t.Fatalf("expected changed=true err=nil, got changed=%v err=%v", changed, err)
	}
	if kills != 1 {
		t.Fatalf("expected 1 SIGHUP, got %d", kills)
	}
	if changed, err := b.Update(context.Background(), true); err != nil || changed {
		t.Fatalf("expected no-op (changed=false), got changed=%v err=%v", changed, err)
	}
	if kills != 1 {
		t.Fatalf("expected no-op on unchanged config, got %d kills", kills)
	}
}

func TestFirstWriteReloadFailureStillRetriesSIGHUP(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "new_nginx.conf")
	pidPath := filepath.Join(dir, "nginx.pid")
	if err := os.WriteFile(pidPath, []byte("54321\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := &config.ProxyConfig{
		ConfigurationFile: dest,
		NginxPIDPath:      pidPath,
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"first.local"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	b, err := NewBackend(cfg, []ServerBinding{{
		Config: cfg.Servers[0],
		Slug:   "srv",
		Routes: []RouteBinding{{Config: cfg.Servers[0].Routes[0], Group: &stubGroup{slug: "rt"}}},
	}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	b.validateFn = func(context.Context, string) error { return nil }
	b.killFn = func(int, syscall.Signal) error { return syscall.ESRCH }
	if _, err := b.Update(context.Background(), true); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH on first write, got %v", err)
	}
	// Second tick with same content must retry SIGHUP because lastReloadFailed==true.
	var retried bool
	b.killFn = func(int, syscall.Signal) error { retried = true; return nil }
	if _, err := b.Update(context.Background(), true); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if !retried {
		t.Fatalf("expected SIGHUP retry after first-write failure")
	}
}

func TestAllZeroWeightsDoesNotEmitEmptyUpstream(t *testing.T) {
	cfg := &config.ProxyConfig{
		Context: map[string]any{},
		Servers: []config.ServerConfig{{
			Hosts: []string{"zero.local"},
			Ports: []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{
				Locations: []string{"/"},
				Sources:   []map[string]any{{"source_class": "static"}},
			}},
		}},
	}
	b, err := NewBackend(cfg, []ServerBinding{{
		Config: cfg.Servers[0],
		Slug:   "srv",
		Routes: []RouteBinding{{
			Config: cfg.Servers[0].Routes[0],
			Group: &stubGroup{
				slug: "rt",
				endpoints: []config.ProxyEndpoint{{
					Host:   "10.0.0.1",
					Port:   8080,
					Weight: 0,
					Audit:  config.AuditItem{Name: "audit", Value: "unhealthy"},
				}},
			},
		}},
	}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	conf, err := b.Render()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(conf, "upstream srvrt") {
		t.Fatalf("must not emit empty upstream block when all weights are 0:\n%s", conf)
	}
	if !strings.Contains(conf, "return 503;") {
		t.Fatalf("expected fallback return 503; when all weights are 0:\n%s", conf)
	}
}

func TestValidateCommandRejectsNonNginxBinary(t *testing.T) {
	cfg := &config.ProxyConfig{
		ConfigurationFile: filepath.Join(t.TempDir(), "nginx.conf"),
		ValidateCommand:   "/bin/sh -c 'echo pwned'",
		Context:           map[string]any{},
		Servers: []config.ServerConfig{{
			Ports:  []config.Port{{Port: "80"}},
			Routes: []config.RouteConfig{{Locations: []string{"/"}, Sources: []map[string]any{{"source_class": "static"}}}},
		}},
	}
	b, err := NewBackend(cfg, []ServerBinding{{
		Config: cfg.Servers[0],
		Slug:   "srv",
		Routes: []RouteBinding{{Config: cfg.Servers[0].Routes[0], Group: &stubGroup{slug: "rt"}}},
	}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Update(context.Background(), false); err == nil || !strings.Contains(err.Error(), "must be nginx") {
		t.Fatalf("expected non-nginx binary rejection, got %v", err)
	}
}

func TestStatsScraper(t *testing.T) {
	body := "Active connections: 17 \nserver accepts handled requests\n 100 99 500 \nReading: 2 Writing: 3 Waiting: 12 \n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	m := metrics.NewWithLabels("h", "e", "d", false)
	scraper := NewStatsScraperWithURL(srv.URL, m, nil)
	if err := scraper.Publish(context.Background()); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	snap, err := m.JSONSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	wants := map[string]float64{
		"nginx_active_connections": 17,
		"nginx_total_accepts":      100,
		"nginx_total_handled":      99,
		"nginx_total_requests":     500,
		"nginx_reading":            2,
		"nginx_writing":            3,
		"nginx_waiting":            12,
	}
	for k, want := range wants {
		if snap[k] != want {
			t.Errorf("metric %s = %v, want %v", k, snap[k], want)
		}
	}
}

func TestRestartPIDFileErrors(t *testing.T) {
	makeBackend := func(pidPath string) *Backend {
		t.Helper()
		cfg := &config.ProxyConfig{
			NginxPIDPath: pidPath,
			Context:      map[string]any{},
			Servers: []config.ServerConfig{{
				Hosts:  []string{"pid.example.com"},
				Ports:  []config.Port{{Port: "80"}},
				Routes: []config.RouteConfig{{Locations: []string{"/"}, Sources: []map[string]any{{"source_class": "static"}}}},
			}},
		}
		b, err := NewBackend(cfg, []ServerBinding{{
			Config: cfg.Servers[0],
			Slug:   "srv",
			Routes: []RouteBinding{{Config: cfg.Servers[0].Routes[0], Group: &stubGroup{slug: "rt"}}},
		}}, nil, nil, nil)
		if err != nil {
			t.Fatalf("NewBackend: %v", err)
		}
		return b
	}

	t.Run("missing pid file", func(t *testing.T) {
		b := makeBackend(filepath.Join(t.TempDir(), "nonexistent.pid"))
		if err := b.Restart(); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected os.ErrNotExist, got %v", err)
		}
	})

	for _, bad := range []string{"not-a-pid\n", "", "0\n", "1\n", "-42\n"} {
		t.Run("invalid pid "+strings.TrimSpace(bad), func(t *testing.T) {
			pidPath := filepath.Join(t.TempDir(), "nginx.pid")
			if err := os.WriteFile(pidPath, []byte(bad), 0o644); err != nil {
				t.Fatal(err)
			}
			b := makeBackend(pidPath)
			b.killFn = func(int, syscall.Signal) error {
				t.Fatalf("killFn must not be called for invalid pid %q", bad)
				return nil
			}
			if err := b.Restart(); err == nil || !strings.Contains(err.Error(), "invalid nginx pid") {
				t.Fatalf("expected invalid nginx pid error for %q, got %v", bad, err)
			}
		})
	}
}
