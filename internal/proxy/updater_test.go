package proxy

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thinker0/aurproxy-go/internal/metrics"
)

type fakeBackend struct {
	updates        atomic.Int32
	restartUpdates atomic.Int32
	metricsCalls   atomic.Int32
	started        atomic.Bool
	stopped        atomic.Bool
}

func (b *fakeBackend) StartDiscovery(context.Context, *time.Time) error {
	b.started.Store(true)
	return nil
}
func (b *fakeBackend) StopDiscovery() { b.stopped.Store(true) }
func (b *fakeBackend) Update(_ context.Context, restart bool) (bool, error) {
	b.updates.Add(1)
	if restart {
		b.restartUpdates.Add(1)
	}
	return true, nil
}
func (b *fakeBackend) PublishMetrics(context.Context) { b.metricsCalls.Add(1) }

func TestUpdaterSetupAndThrottling(t *testing.T) {
	b := &fakeBackend{}
	m := metrics.NewWithLabels("h", "e", "d", false)
	u := NewUpdater(b, 20*time.Millisecond, 200*time.Millisecond, m, nil)

	if err := u.Setup(context.Background()); err != nil {
		t.Fatalf("Setup failed: %v", err)
	}
	if b.updates.Load() != 1 || b.restartUpdates.Load() != 0 {
		t.Fatalf("expected 1 setup update with restart=false, got updates=%d restarts=%d", b.updates.Load(), b.restartUpdates.Load())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := u.Start(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	// Signal multiple updates rapidly within the 200ms throttle window.
	u.SignalUpdate()
	time.Sleep(50 * time.Millisecond)
	u.SignalUpdate()
	time.Sleep(50 * time.Millisecond)
	u.Stop()

	if b.restartUpdates.Load() != 1 {
		t.Fatalf("expected throttled restartUpdates=1, got %d", b.restartUpdates.Load())
	}
	if b.metricsCalls.Load() < 1 {
		t.Fatalf("expected metrics polling calls >= 1")
	}
}
