package share

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

func TestDelayStartAdjuster(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var signaled atomic.Int32
	adj := NewDelayStartAdjuster(
		config.SourceEndpoint{Host: "127.0.0.1", Port: 8080},
		func() { signaled.Add(1) },
		DelayOptions{Seconds: 0.02},
		nil,
	)
	adj.nowFn = func() time.Time { return now }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	adj.Start(ctx)
	defer adj.Stop()

	if s, _ := adj.AuditableShare(); s != 0.0 {
		t.Fatalf("expected 0.0 before activation, got %v", s)
	}
	now = now.Add(time.Second)
	if s, _ := adj.AuditableShare(); s != 1.0 {
		t.Fatalf("expected 1.0 after activation, got %v", s)
	}
	time.Sleep(50 * time.Millisecond)
	if signaled.Load() == 0 {
		t.Fatalf("expected signalUpdate to be called after delay")
	}
}

func TestRampingAdjuster(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	current := base
	adj := NewRampingAdjuster(
		config.SourceEndpoint{Host: "127.0.0.1", Port: 8080},
		func() {},
		RampOptions{RampDelay: 10, RampSeconds: 100, Curve: "linear", UpdateFrequency: 60},
	)
	adj.nowFn = func() time.Time { return current }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	adj.Start(ctx)
	defer adj.Stop()

	if s, _ := adj.AuditableShare(); s != 0.0 {
		t.Fatalf("during delay expected 0.0, got %v", s)
	}
	current = base.Add(60 * time.Second) // 50s into 100s ramp
	if s, _ := adj.AuditableShare(); s != 0.5 {
		t.Fatalf("mid-ramp expected 0.5, got %v", s)
	}
	current = base.Add(120 * time.Second)
	if s, _ := adj.AuditableShare(); s != 1.0 {
		t.Fatalf("post-ramp expected 1.0, got %v", s)
	}
}

func TestHttpHealthCheckAdjusterTransitionsAndHeadMethod(t *testing.T) {
	var code atomic.Int32
	code.Store(200)
	var seenMethod atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod.Store(r.Method)
		w.WriteHeader(int(code.Load()))
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(u.Port())

	m := metrics.NewWithLabels("h", "e", "d", false)
	var updates atomic.Int32
	ep := config.SourceEndpoint{
		Host: u.Hostname(),
		Port: 9999,
		Context: map[string]any{
			"port_map": map[string]int{"health": port},
			"source":   "prod.web.svc.0",
		},
	}

	factories, err := BuildFactories([]map[string]any{{
		"share_adjuster_class": "tellapart.aurproxy.share.adjusters.HttpHealthCheckShareAdjuster",
		"route":                "/health",
		"interval":             0.02,
		"timeout":              1.0,
		"healthy_threshold":    2,
		"unhealthy_threshold":  2,
		"port_name":            "health",
		"http_method":          "HEAD",
	}}, m, nil)
	if err != nil {
		t.Fatalf("BuildFactories failed: %v", err)
	}

	calc := NewCalculator(ep, factories, func() { updates.Add(1) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calc.Start(ctx)
	defer calc.Stop()

	// Wait for healthy transition (2x 200).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s, _ := calc.AuditableShare(); s == 1.0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if s, _ := calc.AuditableShare(); s != 1.0 {
		t.Fatalf("expected share 1.0 after healthy checks, got %v", s)
	}
	if seenMethod.Load() != http.MethodHead {
		t.Fatalf("expected HEAD method, got %v", seenMethod.Load())
	}

	// Flip to 500 -> should transition to unhealthy (share 0.0).
	code.Store(500)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s, _ := calc.AuditableShare(); s == 0.0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if s, _ := calc.AuditableShare(); s != 0.0 {
		t.Fatalf("expected share 0.0 after unhealthy checks, got %v", s)
	}
	if updates.Load() < 2 {
		t.Fatalf("expected at least 2 status transition signals, got %d", updates.Load())
	}
}

func TestHealthCheckURIPreservesQueryStringAndIPv6(t *testing.T) {
	adj := NewHttpHealthCheckAdjuster(
		config.SourceEndpoint{Host: "2001:db8::1", Port: 8080},
		nil,
		HealthCheckOptions{Route: "/health?check=db&fast=1"},
		nil,
		nil,
	)
	got := adj.CheckURI()
	want := "http://[2001:db8::1]:8080/health?check=db&fast=1"
	if got != want {
		t.Fatalf("CheckURI mismatch: got %q, want %q", got, want)
	}
}
