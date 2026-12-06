package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/proxy"
)

func TestCLIParityKebabAndSnakeCaseSetup(t *testing.T) {
	dir := t.TempDir()
	outConf := filepath.Join(dir, "nginx.conf")
	cfgPath := filepath.Join(dir, "config.json")
	cfgJSON := `{
		"configuration_file": "` + outConf + `",
		"stats_port": 18080,
		"servers": [{
			"hosts": ["cli.example.com"],
			"ports": [8080],
			"routes": [{
				"locations": ["/"],
				"sources": [{
					"source_class": "tellapart.aurproxy.source.StaticProxySource",
					"name": "svc",
					"host": "10.9.0.1",
					"port": 9001
				}]
			}]
		}]
	}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	// Test snake_case flags (commandr compatibility) + file:// config + --setup mode.
	err := execute([]string{
		"run",
		"--management_port=19000",
		"--update_period=5",
		"--max_update_frequency=15",
		"--weight_adjustment_delay_seconds=60",
		"--config=file://" + cfgPath,
		"--setup",
	}, slog.Default())
	if err != nil {
		t.Fatalf("execute(run --setup) failed: %v", err)
	}

	rendered, err := os.ReadFile(outConf)
	if err != nil {
		t.Fatalf("expected rendered nginx.conf at %s: %v", outConf, err)
	}
	text := string(rendered)
	for _, want := range []string{
		"server 10.9.0.1:9001 weight=10000;",
		"server_name cli.example.com;",
		"listen 18080;",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in rendered config:\n%s", want, text)
		}
	}
}

func TestLegacyUnsupportedFlagsFailFast(t *testing.T) {
	_, err := parseRunFlags([]string{
		"--management-port=8080",
		"--config={}",
		"--mirror-source={}",
	})
	if err == nil || !strings.Contains(err.Error(), "mirror-source") {
		t.Fatalf("expected fail-fast error for --mirror-source, got %v", err)
	}
}

func TestRealUpdaterStartWithStaticSourceDoesNotDeadlock(t *testing.T) {
	dir := t.TempDir()
	outConf := filepath.Join(dir, "nginx.conf")
	cfg, err := config.LoadConfig(`{
		"configuration_file": "` + outConf + `",
		"servers": [{
			"hosts": ["live.example.com"],
			"ports": [8080],
			"routes": [{
				"locations": ["/"],
				"sources": [{
					"source_class": "tellapart.aurproxy.source.StaticProxySource",
					"name": "svc",
					"host": "10.9.0.1",
					"port": 9001
				}]
			}]
		}]
	}`)
	if err != nil {
		t.Fatal(err)
	}

	var updater *proxy.Updater
	signalUpdate := func() {
		if updater != nil {
			updater.SignalUpdate()
		}
	}
	backend, err := buildNginxBackend(cfg, nil, nil, signalUpdate, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	updater = proxy.NewUpdater(backend, 50*time.Millisecond, 0, nil, slog.Default())

	// Must not deadlock when StaticSource.Start synchronously calls signalUpdate().
	if err := updater.Start(context.Background(), time.Minute); err != nil {
		t.Fatalf("updater.Start failed: %v", err)
	}
	updater.Stop()
}
