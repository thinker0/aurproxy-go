package share

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
)

// DelayOptions configures DelayStartAdjuster.
type DelayOptions struct {
	Seconds float64
}

func parseDelayOptions(raw map[string]any) (DelayOptions, error) {
	v, ok := raw["seconds"]
	if !ok {
		return DelayOptions{}, fmt.Errorf("'seconds' required")
	}
	secs, err := config.ToFloat64(v)
	if err != nil || math.IsNaN(secs) || math.IsInf(secs, 0) || secs < 0 {
		return DelayOptions{}, fmt.Errorf("invalid 'seconds': %v", v)
	}
	return DelayOptions{Seconds: secs}, nil
}

// DelayStartAdjuster returns 0.0 until Seconds have elapsed since Start, then 1.0.
type DelayStartAdjuster struct {
	endpoint     config.SourceEndpoint
	signalUpdate func()
	duration     time.Duration
	logger       *slog.Logger
	nowFn        func() time.Time

	mu             sync.RWMutex
	started        bool
	activationTime time.Time
	cancel         context.CancelFunc
	done           chan struct{}
}

// NewDelayStartAdjuster creates a new DelayStartAdjuster.
func NewDelayStartAdjuster(ep config.SourceEndpoint, signalUpdate func(), opts DelayOptions, logger *slog.Logger) *DelayStartAdjuster {
	if logger == nil {
		logger = slog.Default()
	}
	return &DelayStartAdjuster{
		endpoint:     ep,
		signalUpdate: signalUpdate,
		duration:     time.Duration(opts.Seconds * float64(time.Second)),
		logger:       logger,
		nowFn:        time.Now,
	}
}

// Start arms the one-shot activation timer.
func (d *DelayStartAdjuster) Start(ctx context.Context) {
	d.Stop()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	d.mu.Lock()
	d.started = true
	d.activationTime = d.nowFn().Add(d.duration)
	d.cancel = cancel
	d.done = done
	d.mu.Unlock()

	go func() {
		defer close(done)
		defer cancel()
		timer := time.NewTimer(d.duration)
		defer timer.Stop()
		select {
		case <-runCtx.Done():
			return
		case <-timer.C:
			if d.signalUpdate != nil {
				d.signalUpdate()
			}
		}
	}()
}

// Stop cancels the pending activation timer and waits for the goroutine to exit.
func (d *DelayStartAdjuster) Stop() {
	d.mu.Lock()
	cancel := d.cancel
	done := d.done
	d.cancel = nil
	d.done = nil
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// AuditableShare returns 1.0 once activationTime is reached, else 0.0.
func (d *DelayStartAdjuster) AuditableShare() (float64, config.AuditItem) {
	d.mu.RLock()
	started := d.started
	act := d.activationTime
	d.mu.RUnlock()

	if !started {
		d.logger.Warn("delay adjuster has no start time", "endpoint", d.endpoint.Key())
		return 0.0, config.AuditItem{Name: "delay", Value: "0.0"}
	}
	if !d.nowFn().Before(act) {
		return 1.0, config.AuditItem{Name: "delay", Value: "1.0"}
	}
	return 0.0, config.AuditItem{Name: "delay", Value: "0.0"}
}
