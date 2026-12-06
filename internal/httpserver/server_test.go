package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thinker0/aurproxy-go/internal/lifecycle"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

func TestManagementEndpointsParityAndSecurity(t *testing.T) {
	lc := lifecycle.NewManager(nil)
	var shutdownCount atomic.Int32
	var triggerCount atomic.Int32
	lc.RegisterShutdown(func() { shutdownCount.Add(1) })
	healthy := true
	lc.RegisterHealthCheck(func(context.Context) (bool, string) {
		if healthy {
			return true, "OK"
		}
		return false, "azure pool detached"
	})

	m := metrics.NewWithLabels("h1", "prod", "example.com", false)
	m.UpdateSucceeded.Inc()
	h := NewHandler(lc, m, Options{
		EnablePprof:       true,
		ShutdownToken:     "secret-tok",
		OnShutdownTrigger: func() { triggerCount.Add(1) },
	})

	// /health OK -> 200 "OK"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != 200 || rec.Body.String() != "OK" {
		t.Fatalf("unexpected /health OK: %d %q", rec.Code, rec.Body.String())
	}

	// /health failed -> STILL 200 with failure text (Aurora UI compatibility)
	healthy = false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "Health checks failed: azure pool detached") {
		t.Fatalf("unexpected /health failed: %d %q", rec.Code, rec.Body.String())
	}

	// /metrics includes aurproxy_ metrics AND process/go collectors
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != 200 ||
		!strings.Contains(rec.Body.String(), `aurproxy_update_succeeded_total{domain="example.com",env="prod",host="h1"} 1`) ||
		!strings.Contains(rec.Body.String(), `aurproxy_go_goroutines{domain="example.com",env="prod",host="h1"}`) {
		t.Fatalf("unexpected /metrics: %d %s", rec.Code, rec.Body.String())
	}

	// /metrics.json
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics.json", nil))
	if rec.Code != 200 {
		t.Fatalf("unexpected /metrics.json status: %d", rec.Code)
	}
	var snap map[string]float64
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil || snap["update_succeeded"] != 1 {
		t.Fatalf("unexpected /metrics.json body: %s (%v)", rec.Body.String(), err)
	}

	// /debug/pprof/cmdline must NOT be registered (prevents CLI secret leak)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", nil))
	if rec.Code == 200 && strings.Contains(rec.Body.String(), "test") {
		t.Fatalf("/debug/pprof/cmdline should not expose process command line")
	}

	// POST /quitquitquit without token -> 401
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/quitquitquit", nil))
	if rec.Code != http.StatusUnauthorized || shutdownCount.Load() != 0 {
		t.Fatalf("expected 401 without token, got %d shutdowns=%d", rec.Code, shutdownCount.Load())
	}

	// POST /quitquitquit with Bearer token -> 200, executes shutdown, and /health reports shutting down
	req := httptest.NewRequest(http.MethodPost, "/quitquitquit", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || shutdownCount.Load() != 1 {
		t.Fatalf("unexpected /quitquitquit: code=%d shutdowns=%d", rec.Code, shutdownCount.Load())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if !strings.Contains(rec.Body.String(), "shutting down") {
		t.Fatalf("expected shutting down health text after /quitquitquit, got %q", rec.Body.String())
	}
}
