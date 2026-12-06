package metrics

import (
	"bytes"
	"os"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// Metrics holds all aurproxy Prometheus metrics registered with a dedicated Registry
// and consistent host/env/domain ConstLabels matching Python aurproxy /metrics.
type Metrics struct {
	Registry *prometheus.Registry
	OmitZero bool

	// ProxyUpdater
	UpdateAttempted        prometheus.Counter
	UpdateAttemptSucceeded prometheus.Counter
	UpdateAttemptFailed    *prometheus.CounterVec

	// Backend base
	SignalUpdateException *prometheus.CounterVec

	// Nginx backend
	UpdateSucceeded prometheus.Counter
	UpdateFailed    *prometheus.CounterVec
	RevertSucceeded prometheus.Counter
	RevertFailed    *prometheus.CounterVec

	// Nginx stub_status
	NginxActiveConnections prometheus.Gauge
	NginxTotalAccepts      prometheus.Gauge
	NginxTotalHandled      prometheus.Gauge
	NginxTotalRequests     prometheus.Gauge
	NginxReading           prometheus.Gauge
	NginxWriting           prometheus.Gauge
	NginxWaiting           prometheus.Gauge

	// Source discovery & ServerSet
	SourceDiscoveryStarted     *prometheus.CounterVec
	SourceDiscoveryStopped     *prometheus.CounterVec
	SourceDiscoveryJoined      *prometheus.CounterVec
	SourceDiscoveryLeft        *prometheus.CounterVec
	ServerSetWatchBegin        prometheus.Counter
	ServerSetWatchRestart      prometheus.Counter
	ServerSetNotificationError prometheus.Counter
	ServerSetMemberParseError  prometheus.Counter

	// Healthcheck share adjuster
	Healthy             *prometheus.CounterVec
	Unhealthy           *prometheus.CounterVec
	UpdatedHealthStatus prometheus.Counter
	RunningCallback     *prometheus.CounterVec

	// Traffic mirroring (gor)
	MirrorUpdateAttempted     prometheus.Counter
	MirrorUpdateSucceeded     prometheus.Counter
	MirrorUpdateFailed        prometheus.Counter
	MirrorUpdateSkipped       prometheus.Counter
	MirrorFallbackCommandUsed prometheus.Counter
	MirrorKillAttempted       prometheus.Counter
	MirrorKillSucceeded       prometheus.Counter
	MirrorKillFailed          prometheus.Counter
}

// New creates a Metrics collection bound to a fresh prometheus.Registry.
func New(omitZero bool) *Metrics {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown"
	}
	env := os.Getenv("AURPROXY_ENVIRON")
	if env == "" {
		env = "devel"
	}
	domain := os.Getenv("AURPROXY_DOMAIN")
	if domain == "" {
		domain = "localhost"
	}
	return NewWithLabels(hostname, env, domain, omitZero)
}

// NewWithLabels creates a Metrics collection with explicit host, env, and domain ConstLabels.
func NewWithLabels(host, env, domain string, omitZero bool) *Metrics {
	reg := prometheus.NewRegistry()
	constLabels := prometheus.Labels{
		"host":   host,
		"env":    env,
		"domain": domain,
	}

	m := &Metrics{
		Registry: reg,
		OmitZero: omitZero,

		UpdateAttempted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "update_attempted_total",
			Help:        "Total update_attempted (count)",
			ConstLabels: constLabels,
		}),
		UpdateAttemptSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "update_attempt_succeeded_total",
			Help:        "Total update_attempt_succeeded (count)",
			ConstLabels: constLabels,
		}),
		UpdateAttemptFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "update_attempt_failed_total",
			Help:        "Total update_attempt_failed (count)",
			ConstLabels: constLabels,
		}, []string{"type"}),

		SignalUpdateException: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "signal_update_exception_total",
			Help:        "Total signal_update_exception",
			ConstLabels: constLabels,
		}, []string{"type"}),

		UpdateSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "update_succeeded_total",
			Help:        "Total update_succeeded",
			ConstLabels: constLabels,
		}),
		UpdateFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "update_failed_total",
			Help:        "Total update_failed",
			ConstLabels: constLabels,
		}, []string{"type"}),
		RevertSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "revert_succeeded_total",
			Help:        "Total revert_succeeded",
			ConstLabels: constLabels,
		}),
		RevertFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "revert_failed_total",
			Help:        "Total revert_failed",
			ConstLabels: constLabels,
		}, []string{"type"}),

		NginxActiveConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_active_connections",
			Help:        "Total nginx_active_connections (gauge)",
			ConstLabels: constLabels,
		}),
		NginxTotalAccepts: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_total_accepts",
			Help:        "Total nginx_total_accepts (count)",
			ConstLabels: constLabels,
		}),
		NginxTotalHandled: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_total_handled",
			Help:        "Total nginx_total_handled (count)",
			ConstLabels: constLabels,
		}),
		NginxTotalRequests: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_total_requests",
			Help:        "Total nginx_total_requests (count)",
			ConstLabels: constLabels,
		}),
		NginxReading: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_reading",
			Help:        "Total nginx_reading (gauge)",
			ConstLabels: constLabels,
		}),
		NginxWriting: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_writing",
			Help:        "Total nginx_writing (gauge)",
			ConstLabels: constLabels,
		}),
		NginxWaiting: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace:   "aurproxy",
			Name:        "nginx_waiting",
			Help:        "Total nginx_waiting (gauge)",
			ConstLabels: constLabels,
		}),

		SourceDiscoveryStarted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "source_discovery_started_total",
			Help:        "Total discovery source starts (count)",
			ConstLabels: constLabels,
		}, []string{"source_type"}),
		SourceDiscoveryStopped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "source_discovery_stopped_total",
			Help:        "Total discovery source stops (count)",
			ConstLabels: constLabels,
		}, []string{"source_type"}),
		SourceDiscoveryJoined: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "source_discovery_joined_total",
			Help:        "Total source discovery joins (count)",
			ConstLabels: constLabels,
		}, []string{"source_type"}),
		SourceDiscoveryLeft: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "source_discovery_left_total",
			Help:        "Total source discovery leaves (count)",
			ConstLabels: constLabels,
		}, []string{"source_type"}),

		ServerSetWatchBegin: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "serverset_watch_begin_total",
			Help:        "Total serverset watch begin events (count)",
			ConstLabels: constLabels,
		}),
		ServerSetWatchRestart: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "serverset_watch_restart_total",
			Help:        "Total serverset watch restart events (count)",
			ConstLabels: constLabels,
		}),
		ServerSetNotificationError: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "serverset_notification_error_total",
			Help:        "Total serverset notification worker errors (count)",
			ConstLabels: constLabels,
		}),
		ServerSetMemberParseError: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "serverset_member_parse_error_total",
			Help:        "Total serverset member parse errors (count)",
			ConstLabels: constLabels,
		}),

		Healthy: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "healthy_total",
			Help:        "Total healthy (count)",
			ConstLabels: constLabels,
		}, []string{"source"}),
		Unhealthy: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "unhealthy_total",
			Help:        "Total unhealthy (count)",
			ConstLabels: constLabels,
		}, []string{"source", "type", "status_code"}),
		UpdatedHealthStatus: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "updated_health_status_total",
			Help:        "Total updated_health_status (count)",
			ConstLabels: constLabels,
		}),
		RunningCallback: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "running_callback_total",
			Help:        "Total running_callback (count)",
			ConstLabels: constLabels,
		}, []string{"type"}),

		MirrorUpdateAttempted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_update_attempted_total",
			Help:        "Total mirror update attempts (count)",
			ConstLabels: constLabels,
		}),
		MirrorUpdateSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_update_succeeded_total",
			Help:        "Total mirror update successes (count)",
			ConstLabels: constLabels,
		}),
		MirrorUpdateFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_update_failed_total",
			Help:        "Total mirror update failures (count)",
			ConstLabels: constLabels,
		}),
		MirrorUpdateSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_update_skipped_total",
			Help:        "Total mirror update skips because no update was needed (count)",
			ConstLabels: constLabels,
		}),
		MirrorFallbackCommandUsed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_fallback_command_used_total",
			Help:        "Total fallback mirror command generations (count)",
			ConstLabels: constLabels,
		}),
		MirrorKillAttempted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_kill_attempted_total",
			Help:        "Total attempts to kill running mirror process (count)",
			ConstLabels: constLabels,
		}),
		MirrorKillSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_kill_succeeded_total",
			Help:        "Total successful mirror process kills (count)",
			ConstLabels: constLabels,
		}),
		MirrorKillFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace:   "aurproxy",
			Name:        "mirror_kill_failed_total",
			Help:        "Total failed mirror process kills (count)",
			ConstLabels: constLabels,
		}),
	}

	reg.MustRegister(
		m.UpdateAttempted,
		m.UpdateAttemptSucceeded,
		m.UpdateAttemptFailed,
		m.SignalUpdateException,
		m.UpdateSucceeded,
		m.UpdateFailed,
		m.RevertSucceeded,
		m.RevertFailed,
		m.NginxActiveConnections,
		m.NginxTotalAccepts,
		m.NginxTotalHandled,
		m.NginxTotalRequests,
		m.NginxReading,
		m.NginxWriting,
		m.NginxWaiting,
		m.SourceDiscoveryStarted,
		m.SourceDiscoveryStopped,
		m.SourceDiscoveryJoined,
		m.SourceDiscoveryLeft,
		m.ServerSetWatchBegin,
		m.ServerSetWatchRestart,
		m.ServerSetNotificationError,
		m.ServerSetMemberParseError,
		m.Healthy,
		m.Unhealthy,
		m.UpdatedHealthStatus,
		m.RunningCallback,
		m.MirrorUpdateAttempted,
		m.MirrorUpdateSucceeded,
		m.MirrorUpdateFailed,
		m.MirrorUpdateSkipped,
		m.MirrorFallbackCommandUsed,
		m.MirrorKillAttempted,
		m.MirrorKillSucceeded,
		m.MirrorKillFailed,
	)

	// Register process & Go runtime collectors under aurproxy_ prefix with host/env/domain labels
	// so memory/FD/goroutine leak alerts work seamlessly after Python -> Go migration.
	wrapped := prometheus.WrapRegistererWithPrefix(
		"aurproxy_",
		prometheus.WrapRegistererWith(constLabels, reg),
	)
	wrapped.MustRegister(
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewGoCollector(),
	)

	return m
}

// RenderText renders the registry in Prometheus 0.0.4 text exposition format.
// If OmitZero is true, zero-valued samples are omitted for legacy Python parity.
func (m *Metrics) RenderText() ([]byte, error) {
	mfs, err := m.Registry.Gather()
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, mf := range mfs {
		if m.OmitZero {
			filtered := &dto.MetricFamily{
				Name: mf.Name,
				Help: mf.Help,
				Type: mf.Type,
				Unit: mf.Unit,
			}
			for _, metric := range mf.Metric {
				if val, ok := extractMetricValue(metric); ok && val != 0 {
					filtered.Metric = append(filtered.Metric, metric)
				}
			}
			if len(filtered.Metric) == 0 {
				continue
			}
			mf = filtered
		}
		if err := enc.Encode(mf); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// JSONSnapshot returns a flat map of metric names to summed float64 values for /metrics.json compatibility.
func (m *Metrics) JSONSnapshot() (map[string]float64, error) {
	mfs, err := m.Registry.Gather()
	if err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(mfs))
	for _, mf := range mfs {
		name := strings.TrimPrefix(mf.GetName(), "aurproxy_")
		name = strings.TrimSuffix(name, "_total")
		var sum float64
		for _, metric := range mf.Metric {
			if val, ok := extractMetricValue(metric); ok {
				sum += val
			}
		}
		out[name] = sum
	}
	return out, nil
}

func extractMetricValue(metric *dto.Metric) (float64, bool) {
	if metric == nil {
		return 0, false
	}
	if metric.Counter != nil {
		return metric.Counter.GetValue(), true
	}
	if metric.Gauge != nil {
		return metric.Gauge.GetValue(), true
	}
	if metric.Untyped != nil {
		return metric.Untyped.GetValue(), true
	}
	return 0, false
}
