package share

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

// Adjuster computes a dynamic traffic share in [0.0, 1.0] for a single endpoint.
type Adjuster interface {
	Start(ctx context.Context)
	Stop()
	AuditableShare() (float64, config.AuditItem)
}

// Factory creates an Adjuster bound to a specific endpoint and update callback.
type Factory func(endpoint config.SourceEndpoint, signalUpdate func()) Adjuster

// BuildFactories parses JSON share_adjusters definitions into Factories using
// a static registry supporting legacy Python class paths and short aliases.
func BuildFactories(rawList []map[string]any, m *metrics.Metrics, logger *slog.Logger) ([]Factory, error) {
	if len(rawList) == 0 {
		return nil, nil
	}
	factories := make([]Factory, 0, len(rawList))
	for i, raw := range rawList {
		className := config.ToString(raw["share_adjuster_class"])
		if className == "" {
			return nil, fmt.Errorf("share_adjusters[%d]: 'share_adjuster_class' required", i)
		}
		f, err := buildFactory(className, raw, m, logger)
		if err != nil {
			return nil, fmt.Errorf("share_adjusters[%d] (%s): %w", i, className, err)
		}
		factories = append(factories, f)
	}
	return factories, nil
}

func buildFactory(className string, raw map[string]any, m *metrics.Metrics, logger *slog.Logger) (Factory, error) {
	switch normalizeClassName(className) {
	case "httphealthcheckshareadjuster", "http_health", "health":
		opts, err := parseHealthCheckOptions(raw)
		if err != nil {
			return nil, err
		}
		return func(ep config.SourceEndpoint, signalUpdate func()) Adjuster {
			return NewHttpHealthCheckAdjuster(ep, signalUpdate, opts, m, logger)
		}, nil

	case "rampingshareadjuster", "ramp":
		opts, err := parseRampOptions(raw)
		if err != nil {
			return nil, err
		}
		return func(ep config.SourceEndpoint, signalUpdate func()) Adjuster {
			return NewRampingAdjuster(ep, signalUpdate, opts)
		}, nil

	case "delaystartshareadjuster", "delay":
		opts, err := parseDelayOptions(raw)
		if err != nil {
			return nil, err
		}
		return func(ep config.SourceEndpoint, signalUpdate func()) Adjuster {
			return NewDelayStartAdjuster(ep, signalUpdate, opts, logger)
		}, nil

	default:
		return nil, fmt.Errorf("unsupported share_adjuster_class %q", className)
	}
}

func normalizeClassName(name string) string {
	trimmed := strings.TrimSpace(name)
	if idx := strings.LastIndex(trimmed, "."); idx >= 0 {
		trimmed = trimmed[idx+1:]
	}
	return strings.ToLower(trimmed)
}
