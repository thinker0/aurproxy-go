package share

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
)

// RampOptions configures RampingAdjuster.
type RampOptions struct {
	RampDelay       float64
	RampSeconds     float64
	Curve           string
	UpdateFrequency float64
}

func parseRampOptions(raw map[string]any) (RampOptions, error) {
	delayRaw, ok := raw["ramp_delay"]
	if !ok {
		return RampOptions{}, fmt.Errorf("'ramp_delay' required")
	}
	delay, err := config.ToFloat64(delayRaw)
	if err != nil || math.IsNaN(delay) || math.IsInf(delay, 0) || delay < 0 {
		return RampOptions{}, fmt.Errorf("invalid 'ramp_delay': %v", delayRaw)
	}
	secsRaw, ok := raw["ramp_seconds"]
	if !ok {
		return RampOptions{}, fmt.Errorf("'ramp_seconds' required")
	}
	secs, err := config.ToFloat64(secsRaw)
	if err != nil || math.IsNaN(secs) || math.IsInf(secs, 0) || secs < 0 {
		return RampOptions{}, fmt.Errorf("invalid 'ramp_seconds': %v", secsRaw)
	}
	curve := config.ToString(raw["curve"])
	if curve == "" {
		curve = "linear"
	}
	if curve != "linear" {
		return RampOptions{}, fmt.Errorf("unsupported ramp curve %q", curve)
	}
	freq := 10.0
	if freqRaw, ok := raw["update_frequency"]; ok && freqRaw != nil {
		f, err := config.ToFloat64(freqRaw)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
			return RampOptions{}, fmt.Errorf("invalid 'update_frequency': %v", freqRaw)
		}
		freq = f
	}
	return RampOptions{
		RampDelay:       delay,
		RampSeconds:     secs,
		Curve:           curve,
		UpdateFrequency: freq,
	}, nil
}

// RampingAdjuster linearly ramps an endpoint's share from 0.0 to 1.0 after RampDelay.
type RampingAdjuster struct {
	endpoint     config.SourceEndpoint
	signalUpdate func()
	rampDelay    time.Duration
	rampDuration time.Duration
	updateFreq   time.Duration
	nowFn        func() time.Time

	mu        sync.RWMutex
	startTime time.Time
	endTime   time.Time
	started   bool
	cancel    context.CancelFunc
	done      chan struct{}
}

// NewRampingAdjuster creates a new RampingAdjuster.
func NewRampingAdjuster(ep config.SourceEndpoint, signalUpdate func(), opts RampOptions) *RampingAdjuster {
	freq := opts.UpdateFrequency
	if freq <= 0 {
		freq = 10.0
	}
	updateDur := time.Duration(freq * float64(time.Second))
	if updateDur < time.Millisecond {
		updateDur = time.Millisecond
	}
	return &RampingAdjuster{
		endpoint:     ep,
		signalUpdate: signalUpdate,
		rampDelay:    time.Duration(opts.RampDelay * float64(time.Second)),
		rampDuration: time.Duration(opts.RampSeconds * float64(time.Second)),
		updateFreq:   updateDur,
		nowFn:        time.Now,
	}
}

// Start begins periodic update signaling until the ramp completes.
func (r *RampingAdjuster) Start(ctx context.Context) {
	r.Stop()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	r.mu.Lock()
	r.startTime = r.nowFn().Add(r.rampDelay)
	r.endTime = r.startTime.Add(r.rampDuration)
	r.started = true
	r.cancel = cancel
	r.done = done
	endTime := r.endTime
	r.mu.Unlock()

	go func() {
		defer close(done)
		defer cancel()
		ticker := time.NewTicker(r.updateFreq)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if r.signalUpdate != nil {
					r.signalUpdate()
				}
				if !r.nowFn().Before(endTime) {
					return
				}
			}
		}
	}()
}

// Stop terminates periodic ramp update notifications and waits for goroutine exit.
func (r *RampingAdjuster) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.cancel = nil
	r.done = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// AuditableShare evaluates the linear ramp curve at the current time.
func (r *RampingAdjuster) AuditableShare() (float64, config.AuditItem) {
	r.mu.RLock()
	started := r.started
	startTime := r.startTime
	endTime := r.endTime
	r.mu.RUnlock()

	if !started {
		return 0.0, config.AuditItem{Name: "ramp", Value: "0"}
	}
	shareVal := linearCurve(startTime, endTime, r.nowFn())
	return shareVal, config.AuditItem{
		Name:  "ramp",
		Value: strconv.FormatFloat(shareVal, 'f', -1, 64),
	}
}

func linearCurve(startTime, endTime, asOf time.Time) float64 {
	if !asOf.After(startTime) {
		return 0.0
	}
	if !asOf.Before(endTime) {
		return 1.0
	}
	total := endTime.Sub(startTime).Seconds()
	if total <= 0 {
		return 1.0
	}
	elapsed := asOf.Sub(startTime).Seconds()
	return elapsed / total
}
