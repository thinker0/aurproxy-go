package proxy

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/metrics"
)

// Backend is the interface between ProxyUpdater and a concrete proxy backend (Nginx).
type Backend interface {
	StartDiscovery(ctx context.Context, weightAdjustmentStart *time.Time) error
	StopDiscovery()
	Update(ctx context.Context, restartProxy bool) (changed bool, err error)
	PublishMetrics(ctx context.Context)
}

// Updater coordinates periodic config regeneration, rate limiting, and metrics polling.
// lifecycleMu serializes Start/Stop/Setup without ever being acquired by SignalUpdate/tryUpdate,
// eliminating lock re-entrancy deadlocks when StartDiscovery synchronously signals updates.
type Updater struct {
	backend            Backend
	updatePeriod       time.Duration
	maxUpdateFrequency time.Duration
	metrics            *metrics.Metrics
	logger             *slog.Logger
	nowFn              func() time.Time

	lifecycleMu sync.Mutex
	started     bool
	cancel      context.CancelFunc
	wg          sync.WaitGroup

	stateMu     sync.Mutex
	needsUpdate bool
	lastUpdated time.Time
}

// NewUpdater creates a new ProxyUpdater.
func NewUpdater(
	backend Backend,
	updatePeriod time.Duration,
	maxUpdateFrequency time.Duration,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Updater {
	if updatePeriod <= 0 {
		updatePeriod = 2 * time.Second
	}
	if maxUpdateFrequency < 0 {
		maxUpdateFrequency = 0
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Updater{
		backend:            backend,
		updatePeriod:       updatePeriod,
		maxUpdateFrequency: maxUpdateFrequency,
		metrics:            m,
		logger:             logger,
		nowFn:              time.Now,
		needsUpdate:        true,
	}
}

// SignalUpdate marks configuration dirty so the next eligible tick regenerates it.
func (u *Updater) SignalUpdate() {
	u.stateMu.Lock()
	u.needsUpdate = true
	u.stateMu.Unlock()
}

// Setup runs a single discovery snapshot and renders configuration without sending SIGHUP.
func (u *Updater) Setup(ctx context.Context) error {
	u.lifecycleMu.Lock()
	defer u.lifecycleMu.Unlock()

	if err := u.backend.StartDiscovery(ctx, nil); err != nil {
		return err
	}
	defer u.backend.StopDiscovery()
	_, err := u.runUpdate(ctx, false)
	return err
}

// Start starts service discovery and launches the periodic update and metrics loops.
func (u *Updater) Start(ctx context.Context, weightAdjustmentDelay time.Duration) error {
	u.lifecycleMu.Lock()
	defer u.lifecycleMu.Unlock()

	if u.started {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	startAt := u.nowFn().Add(weightAdjustmentDelay)
	if err := u.backend.StartDiscovery(runCtx, &startAt); err != nil {
		cancel()
		return err
	}
	u.cancel = cancel
	u.started = true
	u.wg.Add(2)

	go u.updateLoop(runCtx)
	go u.metricsLoop(runCtx)
	return nil
}

// Stop stops background loops and discovery cleanly.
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
	u.backend.StopDiscovery()
}

func (u *Updater) updateLoop(ctx context.Context) {
	defer u.wg.Done()
	// Attempt initial apply immediately on startup instead of waiting a full updatePeriod.
	u.tryUpdate(ctx)

	ticker := time.NewTicker(u.updatePeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			u.tryUpdate(ctx)
		}
	}
}

func (u *Updater) metricsLoop(ctx context.Context) {
	defer u.wg.Done()
	ticker := time.NewTicker(u.updatePeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			u.backend.PublishMetrics(ctx)
		}
	}
}

func (u *Updater) tryUpdate(ctx context.Context) {
	if u.metrics != nil {
		u.metrics.UpdateAttempted.Inc()
	}

	now := u.nowFn()
	u.stateMu.Lock()
	due := u.needsUpdate && (u.lastUpdated.IsZero() || now.Sub(u.lastUpdated) >= u.maxUpdateFrequency)
	if due {
		u.needsUpdate = false
	}
	u.stateMu.Unlock()

	if !due {
		return
	}

	changed, err := u.runUpdate(ctx, true)
	completedAt := u.nowFn()

	u.stateMu.Lock()
	if changed || err != nil {
		u.lastUpdated = completedAt
	}
	if err != nil {
		u.needsUpdate = true
	}
	u.stateMu.Unlock()

	if err != nil {
		if u.metrics != nil {
			u.metrics.UpdateAttemptFailed.WithLabelValues("update_error").Inc()
		}
		u.logger.Error("failed to update proxy configuration", "error", err)
	}
}

func (u *Updater) runUpdate(ctx context.Context, restartProxy bool) (bool, error) {
	changed, err := u.backend.Update(ctx, restartProxy)
	if err != nil {
		return changed, err
	}
	if u.metrics != nil {
		u.metrics.UpdateAttemptSucceeded.Inc()
	}
	return changed, nil
}
