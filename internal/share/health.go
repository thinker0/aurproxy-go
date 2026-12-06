package share

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

const (
	StatusInitializing = "initializing"
	StatusHealthy      = "healthy"
	StatusUnhealthy    = "unhealthy"

	ResultSuccess         = "success"
	ResultErrorCode       = "error_code"
	ResultTimeout         = "timeout"
	ResultConnectionError = "connection_error"
	ResultUnknownError    = "unknown_error"
)

// HealthCheckOptions configures HttpHealthCheckAdjuster.
type HealthCheckOptions struct {
	Route              string
	Interval           time.Duration
	Timeout            time.Duration
	UnhealthyThreshold int
	HealthyThreshold   int
	PortName           string
	HTTPMethod         string
}

func parseHealthCheckOptions(raw map[string]any) (HealthCheckOptions, error) {
	opts := HealthCheckOptions{
		Route:              "/health",
		Interval:           5 * time.Second,
		Timeout:            3 * time.Second,
		UnhealthyThreshold: 2,
		HealthyThreshold:   2,
		HTTPMethod:         http.MethodGet,
	}
	if v := config.ToString(raw["route"]); v != "" {
		opts.Route = v
	}
	if v, ok := raw["interval"]; ok && v != nil {
		iv, err := config.ToFloat64(v)
		if err != nil || math.IsNaN(iv) || math.IsInf(iv, 0) || iv <= 0 {
			return opts, fmt.Errorf("invalid 'interval': %v", v)
		}
		opts.Interval = time.Duration(iv * float64(time.Second))
	}
	if v, ok := raw["timeout"]; ok && v != nil {
		tv, err := config.ToFloat64(v)
		if err != nil || math.IsNaN(tv) || math.IsInf(tv, 0) || tv <= 0 {
			return opts, fmt.Errorf("invalid 'timeout': %v", v)
		}
		opts.Timeout = time.Duration(tv * float64(time.Second))
	}
	if v, ok := raw["unhealthy_threshold"]; ok && v != nil {
		u, err := config.ToInt(v)
		if err != nil || u <= 0 {
			return opts, fmt.Errorf("invalid 'unhealthy_threshold': %v", v)
		}
		opts.UnhealthyThreshold = u
	}
	if v, ok := raw["healthy_threshold"]; ok && v != nil {
		h, err := config.ToInt(v)
		if err != nil || h <= 0 {
			return opts, fmt.Errorf("invalid 'healthy_threshold': %v", v)
		}
		opts.HealthyThreshold = h
	}
	if v := config.ToString(raw["port_name"]); v != "" {
		opts.PortName = v
	}
	if v := config.ToString(raw["http_method"]); v != "" {
		m := strings.ToUpper(v)
		if m != http.MethodGet && m != http.MethodHead {
			return opts, fmt.Errorf("http_method only supports GET, HEAD (got %q)", v)
		}
		opts.HTTPMethod = m
	}
	return opts, nil
}

var sharedHealthTransport = &http.Transport{
	DialContext: (&net.Dialer{
		Timeout: 5 * time.Second,
	}).DialContext,
	MaxIdleConns:        512,
	MaxIdleConnsPerHost: 4,
	IdleConnTimeout:     30 * time.Second,
}

const maxHealthBodyDrainBytes = 1 << 20 // 1 MiB cap

// HttpHealthCheckAdjuster performs periodic HTTP health checks on a single endpoint.
type HttpHealthCheckAdjuster struct {
	endpoint     config.SourceEndpoint
	signalUpdate func()
	opts         HealthCheckOptions
	metrics      *metrics.Metrics
	logger       *slog.Logger
	client       *http.Client

	mu      sync.RWMutex
	status  string
	results []string
	maxLen  int
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewHttpHealthCheckAdjuster creates a new HttpHealthCheckAdjuster.
func NewHttpHealthCheckAdjuster(
	ep config.SourceEndpoint,
	signalUpdate func(),
	opts HealthCheckOptions,
	m *metrics.Metrics,
	logger *slog.Logger,
) *HttpHealthCheckAdjuster {
	if logger == nil {
		logger = slog.Default()
	}
	if opts.Interval < time.Millisecond {
		if opts.Interval <= 0 {
			opts.Interval = 5 * time.Second
		} else {
			opts.Interval = time.Millisecond
		}
	}
	if opts.Timeout < time.Millisecond {
		if opts.Timeout <= 0 {
			opts.Timeout = 3 * time.Second
		} else {
			opts.Timeout = time.Millisecond
		}
	}
	if opts.HealthyThreshold <= 0 {
		opts.HealthyThreshold = 2
	}
	if opts.UnhealthyThreshold <= 0 {
		opts.UnhealthyThreshold = 2
	}
	if opts.Route == "" {
		opts.Route = "/health"
	}
	if opts.HTTPMethod == "" {
		opts.HTTPMethod = http.MethodGet
	}

	return &HttpHealthCheckAdjuster{
		endpoint:     ep,
		signalUpdate: signalUpdate,
		opts:         opts,
		metrics:      m,
		logger:       logger,
		client: &http.Client{
			Timeout:   opts.Timeout,
			Transport: sharedHealthTransport,
			// Do not follow 3xx redirects during health checks (prevents SSRF & false 200 healthy).
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		status: StatusInitializing,
		maxLen: opts.HealthyThreshold + opts.UnhealthyThreshold,
	}
}

// Status returns the current health status string.
func (h *HttpHealthCheckAdjuster) Status() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.status
}

// CheckURI returns the resolved HTTP healthcheck URI safely using net.JoinHostPort and url.URL,
// preserving any query string in route (e.g. "/health?check=db").
func (h *HttpHealthCheckAdjuster) CheckURI() string {
	port := h.endpoint.PortForName(h.opts.PortName)
	route := h.opts.Route
	if route == "" {
		route = "/health"
	} else if !strings.HasPrefix(route, "/") {
		route = "/" + route
	}
	pathPart, rawQuery, _ := strings.Cut(route, "?")
	u := url.URL{
		Scheme:   "http",
		Host:     net.JoinHostPort(h.endpoint.Host, strconv.Itoa(port)),
		Path:     pathPart,
		RawQuery: rawQuery,
	}
	return u.String()
}

// Start begins periodic health checks with slight startup jitter to avoid probe storms.
func (h *HttpHealthCheckAdjuster) Start(ctx context.Context) {
	h.Stop()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.mu.Lock()
	h.cancel = cancel
	h.done = done
	h.mu.Unlock()

	h.logger.Info("started health checker", "uri", h.CheckURI(), "method", h.opts.HTTPMethod)

	go func() {
		defer close(done)
		defer cancel()
		initialDelay := h.opts.Interval
		if jitterRange := int64(h.opts.Interval) / 5; jitterRange > 0 {
			initialDelay += time.Duration(rand.Int64N(jitterRange))
		}
		timer := time.NewTimer(initialDelay)
		defer timer.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-timer.C:
				h.checkOnce(runCtx)
				if runCtx.Err() != nil {
					return
				}
				timer.Reset(h.opts.Interval)
			}
		}
	}()
}

// Stop stops periodic health checks and waits for the worker goroutine to exit.
func (h *HttpHealthCheckAdjuster) Stop() {
	h.mu.Lock()
	cancel := h.cancel
	done := h.done
	h.cancel = nil
	h.done = nil
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
		h.logger.Info("stopped health checker", "uri", h.CheckURI())
	}
}

// AuditableShare returns 1.0 if healthy, else 0.0.
func (h *HttpHealthCheckAdjuster) AuditableShare() (float64, config.AuditItem) {
	if h.Status() == StatusHealthy {
		return 1.0, config.AuditItem{Name: "health", Value: "1.0"}
	}
	return 0.0, config.AuditItem{Name: "health", Value: "0.0"}
}

func (h *HttpHealthCheckAdjuster) checkOnce(ctx context.Context) {
	source := h.endpoint.SourceLabel()
	uri := h.CheckURI()

	req, err := http.NewRequestWithContext(ctx, h.opts.HTTPMethod, uri, nil)
	if err != nil {
		h.recordUnhealthy(source, ResultUnknownError, 502)
		h.updateStatus(ResultUnknownError, source)
		return
	}

	resp, err := h.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		resType, statusCode := classifyHTTPError(err)
		h.recordUnhealthy(source, resType, statusCode)
		h.logger.Error("health check failed", "source", source, "uri", uri, "result", resType, "error", err)
		h.updateStatus(resType, source)
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxHealthBodyDrainBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusOK {
		if h.metrics != nil {
			h.metrics.Healthy.WithLabelValues(source).Inc()
		}
		h.logger.Debug("health check succeeded", "source", source, "uri", uri, "status_code", resp.StatusCode)
		h.updateStatus(ResultSuccess, source)
		return
	}

	h.recordUnhealthy(source, ResultErrorCode, resp.StatusCode)
	h.logger.Error("health check non-200", "source", source, "uri", uri, "status_code", resp.StatusCode)
	h.updateStatus(ResultErrorCode, source)
}

func (h *HttpHealthCheckAdjuster) recordUnhealthy(source, resType string, statusCode int) {
	if h.metrics != nil {
		h.metrics.Unhealthy.WithLabelValues(source, resType, strconv.Itoa(statusCode)).Inc()
	}
}

func (h *HttpHealthCheckAdjuster) updateStatus(checkResult, source string) {
	h.mu.Lock()
	h.results = append(h.results, checkResult)
	if len(h.results) > h.maxLen {
		h.results = h.results[len(h.results)-h.maxLen:]
	}

	calculated := h.status
	if len(h.results) >= h.opts.HealthyThreshold {
		tail := h.results[len(h.results)-h.opts.HealthyThreshold:]
		allHealthy := true
		for _, r := range tail {
			if r != ResultSuccess {
				allHealthy = false
				break
			}
		}
		if allHealthy {
			calculated = StatusHealthy
		}
	}
	if len(h.results) >= h.opts.UnhealthyThreshold {
		tail := h.results[len(h.results)-h.opts.UnhealthyThreshold:]
		allUnhealthy := true
		for _, r := range tail {
			if r == ResultSuccess {
				allUnhealthy = false
				break
			}
		}
		if allUnhealthy {
			calculated = StatusUnhealthy
		}
	}

	changed := h.status != calculated
	oldStatus := h.status
	if changed {
		h.status = calculated
	}
	h.mu.Unlock()

	if changed {
		if h.metrics != nil {
			h.metrics.UpdatedHealthStatus.Inc()
		}
		h.logger.Info("updated health status",
			"source", source,
			"uri", h.CheckURI(),
			"transition", fmt.Sprintf("%s -> %s", oldStatus, calculated))
		if h.signalUpdate != nil {
			h.signalUpdate()
		}
	}
}

func classifyHTTPError(err error) (string, int) {
	if errors.Is(err, context.DeadlineExceeded) {
		return ResultTimeout, http.StatusGatewayTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return ResultTimeout, http.StatusGatewayTimeout
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return ResultConnectionError, http.StatusServiceUnavailable
	}
	return ResultUnknownError, http.StatusBadGateway
}
