package source

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

// BuildSource instantiates a concrete Source from a JSON config map, supporting
// both legacy Python dotted class paths and short Go aliases.
func BuildSource(
	raw map[string]any,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	logger *slog.Logger,
) (Source, error) {
	className := config.ToString(raw["source_class"])
	if className == "" {
		return nil, fmt.Errorf("'source_class' required")
	}

	var factories []share.Factory
	if saRaw, ok := raw["share_adjusters"]; ok && saRaw != nil {
		list, err := toMapSlice(saRaw)
		if err != nil {
			return nil, fmt.Errorf("invalid share_adjusters: %w", err)
		}
		factories, err = share.BuildFactories(list, m, logger)
		if err != nil {
			return nil, err
		}
	}

	switch normalizeClass(className) {
	case "auroraproxysource", "aurorasource", "aurora":
		return NewAuroraSource(raw, pool, m, signalUpdate, factories, logger)
	case "auroramasterproxysource", "aurora_master":
		return NewAuroraMasterSource(raw, pool, m, signalUpdate, factories, logger)
	case "serversetsource", "serverset":
		return NewServerSetSource(ServerSetOptions{
			Path:           config.ToString(raw["path"]),
			ZKServers:      config.ToString(raw["zk_servers"]),
			Endpoint:       config.ToString(raw["endpoint"]),
			ZKMemberPrefix: config.ToString(raw["zk_member_prefix"]),
			Cluster:        config.ToString(raw["cluster"]),
			Role:           config.ToString(raw["role"]),
			Env:            config.ToString(raw["env"]),
			Job:            config.ToString(raw["job"]),
			SourceType:     "serversetsource",
		}, pool, m, signalUpdate, factories, logger)
	case "mesosmasterproxysource", "mesos_master":
		return NewMesosMasterSource(raw, pool, m, signalUpdate, factories, logger)
	case "curatorservicediscoverysource", "curator":
		return NewCuratorSource(raw, pool, m, signalUpdate, factories, logger)
	case "staticproxysource", "static":
		return NewStaticSource(raw, signalUpdate, factories, logger)
	case "staticlistproxysource", "static_list":
		return NewStaticListSource(raw, signalUpdate, factories, logger)
	case "apisource", "apiproxysource", "api":
		return NewAPISource(raw, pool, m, signalUpdate, factories, logger)
	default:
		return nil, fmt.Errorf("unsupported source_class %q", className)
	}
}

func normalizeClass(name string) string {
	trimmed := strings.TrimSpace(name)
	if idx := strings.LastIndex(trimmed, "."); idx >= 0 {
		trimmed = trimmed[idx+1:]
	}
	return strings.ToLower(trimmed)
}

func toMapSlice(raw any) ([]map[string]any, error) {
	switch xs := raw.(type) {
	case []map[string]any:
		return xs, nil
	case []any:
		out := make([]map[string]any, 0, len(xs))
		for i, item := range xs {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("element %d is %T, expected object", i, item)
			}
			out = append(out, m)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("expected array, got %T", raw)
	}
}
