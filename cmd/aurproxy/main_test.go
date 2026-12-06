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
		"--sentry-dsn=https://example@sentry.io/1",
	})
	if err == nil || !strings.Contains(err.Error(), "sentry-dsn") {
		t.Fatalf("expected fail-fast error for --sentry-dsn, got %v", err)
	}
}

func TestCLIParityMirrorAndReplaySetup(t *testing.T) {
	dir := t.TempDir()
	replayCmdPath := filepath.Join(dir, "replay.sh")
	pidPath := filepath.Join(dir, "replay.pid")
	srcJSON := `{"source_class":"tellapart.aurproxy.source.StaticProxySource","name":"dst","host":"10.9.0.2","port":8080}`

	if err := execute([]string{
		"run_replay",
		"--management_port=19001",
		"--replay_port=28020",
		"--replay_source=" + srcJSON,
		"--replay_max_qps=50",
		"--replay_pid_path=" + pidPath,
		"--replay_command_path=" + replayCmdPath,
		"--setup",
	}, slog.Default()); err != nil {
		t.Fatalf("execute(run_replay --setup) failed: %v", err)
	}
	raw, err := os.ReadFile(replayCmdPath)
	if err != nil {
		t.Fatalf("read replay script: %v", err)
	}
	if !strings.Contains(string(raw), `--input-tcp 0.0.0.0:28020 --output-http "10.9.0.2:8080|50"`) {
		t.Fatalf("unexpected replay script:\n%s", string(raw))
	}
}

func TestCLIOAuth2SetupAndJinja2Diagnostic(t *testing.T) {
	dir := t.TempDir()
	outConf := filepath.Join(dir, "generated.conf")
	cfgPath := filepath.Join(dir, "basic.json")
	cfgJSON := `{
		"configuration_file": "` + outConf + `",
		"servers": [{
			"hosts": ["app.example.test"],
			"ports": [8080],
			"routes": [{
				"locations": ["/protected/"],
				"context": {"oauth2": "oauth2"},
				"sources": [{
					"source_class": "static",
					"name": "synthetic",
					"host": "127.0.0.1",
					"port": 18080
				}]
			}]
		}]
	}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := execute([]string{"run", "--setup", "--config", "file://" + cfgPath}, slog.Default()); err != nil {
		t.Fatalf("run --setup with oauth2 route failed: %v", err)
	}
	rendered, err := os.ReadFile(outConf)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"location /protected/ {",
		"auth_request /oauth2/auth;",
		"error_page 401 = /oauth2/sign_in;",
	} {
		if !strings.Contains(string(rendered), want) {
			t.Errorf("missing %q in generated.conf:\n%s", want, string(rendered))
		}
	}

	// Passing a legacy Jinja2 template must render cleanly via gonja/v2.
	jinjaPath := filepath.Join(dir, "legacy.template")
	if err := os.WriteFile(jinjaPath, []byte("worker_processes {{ context.worker_processes or 4 }};\n{% if context.enabled %}\nevents {}\n{% endif %}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jinjaOut := filepath.Join(dir, "jinja_generated.conf")
	jinjaCfgPath := filepath.Join(dir, "jinja.json")
	jinjaCfg := `{
		"configuration_file": "` + jinjaOut + `",
		"template_file": "` + jinjaPath + `",
		"context": {"worker_processes": 12, "enabled": true},
		"servers": [{
			"hosts": ["app.example.test"],
			"ports": [8080],
			"routes": [{
				"locations": ["/protected/"],
				"sources": [{
					"source_class": "static",
					"name": "synthetic",
					"host": "127.0.0.1",
					"port": 18080
				}]
			}]
		}]
	}`
	if err := os.WriteFile(jinjaCfgPath, []byte(jinjaCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := execute([]string{"run", "--setup", "--config", "file://" + jinjaCfgPath}, slog.Default()); err != nil {
		t.Fatalf("run --setup with Jinja2 template failed: %v", err)
	}
	jinjaRendered, err := os.ReadFile(jinjaOut)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(jinjaRendered), "worker_processes 12;") || !strings.Contains(string(jinjaRendered), "events {}") {
		t.Fatalf("unexpected Jinja2 rendered config:\n%s", string(jinjaRendered))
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
	backend, _, err := buildNginxBackend(cfg, nil, nil, signalUpdate, slog.Default())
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
