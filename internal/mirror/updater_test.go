package mirror

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/source"
)

func newStaticMirrorSource(t *testing.T) *source.StaticSource {
	t.Helper()
	src, err := source.NewStaticSource(map[string]any{
		"name": "base",
		"host": "127.0.0.1",
		"port": 80,
	}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewStaticSource: %v", err)
	}
	return src
}

func TestParsePortsAndAcceptsZeroMaxQPS(t *testing.T) {
	ports, err := ParsePorts("8080,8081")
	if err != nil || len(ports) != 2 || ports[0] != 8080 || ports[1] != 8081 {
		t.Fatalf("ParsePorts(8080,8081) = %v, %v", ports, err)
	}
	if _, err := ParsePorts(""); err == nil {
		t.Fatalf("expected error on empty ports")
	}
	if _, err := ParsePorts("99999"); err == nil {
		t.Fatalf("expected error on out-of-range port")
	}

	u, err := NewUpdater(Options{
		Source:             newStaticMirrorSource(t),
		Ports:              ports,
		MaxQPS:             0,
		MaxUpdateFrequency: 15 * time.Second,
		PIDPath:            filepath.Join(t.TempDir(), "gor.pid"),
		CommandPath:        filepath.Join(t.TempDir(), "dynamic.sh"),
	})
	if err != nil {
		t.Fatalf("NewUpdater with MaxQPS=0 failed: %v", err)
	}
	if u == nil {
		t.Fatalf("expected non-nil Updater")
	}
}

func TestMirrorAndReplayTemplateParity(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, "mirror.pid")
	src := newStaticMirrorSource(t)
	_ = src.Start(context.Background())

	mirrorUpdater, err := NewUpdater(Options{
		Source:       src,
		Ports:        []int{8080, 8081},
		MaxQPS:       100,
		TemplatePath: DefaultMirrorTemplatePath,
		PIDPath:      pidPath,
		CommandPath:  filepath.Join(dir, "mirror.sh"),
	})
	if err != nil {
		t.Fatalf("NewUpdater mirror: %v", err)
	}
	gotMirror, err := mirrorUpdater.GenerateCommand()
	if err != nil {
		t.Fatalf("GenerateCommand mirror: %v", err)
	}
	wantMirror := "#!/bin/bash\necho $$ > " + pidPath + "\nexec /opt/go/bin/gor -output-http-stats -stats --input-raw :8080 --input-raw :8081 --output-tcp \"127.0.0.1:80|100\"\n"
	if gotMirror != wantMirror {
		t.Fatalf("mirror command mismatch:\n got: %q\nwant: %q", gotMirror, wantMirror)
	}

	replayUpdater, err := NewUpdater(Options{
		Source:       src,
		Ports:        []int{28020},
		MaxQPS:       50,
		TemplatePath: DefaultReplayTemplatePath,
		PIDPath:      pidPath,
		CommandPath:  filepath.Join(dir, "replay.sh"),
	})
	if err != nil {
		t.Fatalf("NewUpdater replay: %v", err)
	}
	gotReplay, err := replayUpdater.GenerateCommand()
	if err != nil {
		t.Fatalf("GenerateCommand replay: %v", err)
	}
	wantReplay := "#!/bin/bash\necho $$ > " + pidPath + "\nexec /opt/go/bin/gor -output-http-stats -stats --input-tcp 0.0.0.0:28020 --output-http \"127.0.0.1:80|50\"\n"
	if gotReplay != wantReplay {
		t.Fatalf("replay command mismatch:\n got: %q\nwant: %q", gotReplay, wantReplay)
	}
}

func TestFallbackMetricAndSkippedMetric(t *testing.T) {
	dir := t.TempDir()
	cmdPath := filepath.Join(dir, "dynamic.sh")
	m := metrics.NewWithLabels("h", "e", "d", false)
	src := newStaticMirrorSource(t) // not started -> 0 endpoints

	u, err := NewUpdater(Options{
		Source:      src,
		Ports:       []int{8080},
		MaxQPS:      10,
		PIDPath:     filepath.Join(dir, "mirror.pid"),
		CommandPath: cmdPath,
		Metrics:     m,
	})
	if err != nil {
		t.Fatal(err)
	}

	// First update with no endpoints -> uses fallback command & increments fallback metric.
	if err := u.Update(context.Background(), false); err != nil {
		t.Fatalf("Update(false): %v", err)
	}
	raw, err := os.ReadFile(cmdPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), FallbackMessage) {
		t.Fatalf("expected fallback message in %q", string(raw))
	}
	// Second update without signal -> skipped metric incremented.
	if err := u.Update(context.Background(), false); err != nil {
		t.Fatalf("Update skipped: %v", err)
	}

	textBytes, err := m.RenderText()
	if err != nil {
		t.Fatal(err)
	}
	text := string(textBytes)
	for _, want := range []string{
		`aurproxy_mirror_fallback_command_used_total{domain="d",env="e",host="h"} 1`,
		`aurproxy_mirror_update_succeeded_total{domain="d",env="e",host="h"} 1`,
		`aurproxy_mirror_update_skipped_total{domain="d",env="e",host="h"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in metrics:\n%s", want, text)
		}
	}
}

func TestKillRunningVerifiesCmdlineAndSendsSIGKILL(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, "gor.pid")
	if err := os.WriteFile(pidPath, []byte("1234\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := metrics.NewWithLabels("h", "e", "d", false)
	u, err := NewUpdater(Options{
		Source:      newStaticMirrorSource(t),
		Ports:       []int{8080},
		MaxQPS:      10,
		PIDPath:     pidPath,
		CommandPath: filepath.Join(dir, "dynamic.sh"),
		Metrics:     m,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Reject unrelated process cmdline.
	u.cmdlineFn = func(pid int) (string, error) {
		return "/usr/sbin/sshd -D", nil
	}
	u.killFn = func(int, syscall.Signal) error {
		t.Fatalf("must not kill unrelated process")
		return nil
	}
	if err := u.killRunning(); err == nil || !strings.Contains(err.Error(), "unexpected cmdline") {
		t.Fatalf("expected unexpected cmdline error, got %v", err)
	}

	// Kill valid gor process.
	var killedPID int
	var killedSig syscall.Signal
	u.cmdlineFn = func(pid int) (string, error) {
		return "/opt/go/bin/gor --input-raw :8080", nil
	}
	u.killFn = func(pid int, sig syscall.Signal) error {
		killedPID = pid
		killedSig = sig
		return nil
	}
	if err := u.killRunning(); err != nil {
		t.Fatalf("killRunning valid gor process failed: %v", err)
	}
	if killedPID != 1234 || killedSig != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL to pid 1234, got (%d, %v)", killedPID, killedSig)
	}
}

func TestSetupDoesNotStartPeriodicLoop(t *testing.T) {
	dir := t.TempDir()
	cmdPath := filepath.Join(dir, "dynamic.sh")
	u, err := NewUpdater(Options{
		Source:             newStaticMirrorSource(t),
		Ports:              []int{8080},
		MaxQPS:             25,
		MaxUpdateFrequency: 20 * time.Millisecond,
		PIDPath:            filepath.Join(dir, "mirror.pid"),
		CommandPath:        cmdPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := u.Setup(context.Background()); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if u.started {
		t.Fatalf("Setup must not leave periodic loop running")
	}
	info, err := os.Stat(cmdPath)
	if err != nil {
		t.Fatalf("expected generated script at %s: %v", cmdPath, err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable script permissions, got %v", info.Mode().Perm())
	}
}
