package main

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/thinker0/aurproxy-go/internal/backend/nginx"
	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/source"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

func buildNginxBackend(
	cfg *config.ProxyConfig,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	logger *slog.Logger,
) (*nginx.Backend, []func(mux *http.ServeMux), error) {
	servers := make([]nginx.ServerBinding, 0, len(cfg.Servers))
	var extraRoutes []func(mux *http.ServeMux)
	collectRoutes := func(srcs []source.Source) {
		for _, src := range srcs {
			if rr, ok := src.(source.RouteRegistrar); ok {
				extraRoutes = append(extraRoutes, rr.RegisterRoutes)
			}
		}
	}
	for i, srv := range cfg.Servers {
		useSSL := false
		for _, p := range srv.Ports {
			if p.UseSSL {
				useSSL = true
			}
		}
		sb := nginx.ServerBinding{
			Config: srv,
			Slug:   config.ServerSlug(srv.Hosts, srv.Ports),
			UseSSL: useSSL,
		}

		for j, rc := range srv.Routes {
			primary, err := buildSources(rc.Sources, pool, m, signalUpdate, logger)
			if err != nil {
				return nil, nil, fmt.Errorf("server[%d].routes[%d].sources: %w", i, j, err)
			}
			overflow, err := buildSources(rc.OverflowSources, pool, m, signalUpdate, logger)
			if err != nil {
				return nil, nil, fmt.Errorf("server[%d].routes[%d].overflow_sources: %w", i, j, err)
			}
			collectRoutes(primary)
			collectRoutes(overflow)
			gm, err := source.NewGroupManager(primary, overflow, rc.OverflowThresholdPct, signalUpdate, logger)
			if err != nil {
				return nil, nil, err
			}
			sb.Routes = append(sb.Routes, nginx.RouteBinding{
				Config: rc,
				Group:  gm,
			})
		}

		for j, stc := range srv.Streams {
			primary, err := buildSources(stc.Sources, pool, m, signalUpdate, logger)
			if err != nil {
				return nil, nil, fmt.Errorf("server[%d].streams[%d].sources: %w", i, j, err)
			}
			overflow, err := buildSources(stc.OverflowSources, pool, m, signalUpdate, logger)
			if err != nil {
				return nil, nil, fmt.Errorf("server[%d].streams[%d].overflow_sources: %w", i, j, err)
			}
			collectRoutes(primary)
			collectRoutes(overflow)
			gm, err := source.NewGroupManager(primary, overflow, stc.OverflowThresholdPct, signalUpdate, logger)
			if err != nil {
				return nil, nil, err
			}
			sb.Streams = append(sb.Streams, nginx.StreamBinding{Group: gm})
		}

		servers = append(servers, sb)
	}

	b, err := nginx.NewBackend(cfg, servers, m, signalUpdate, logger)
	if err != nil {
		return nil, nil, err
	}
	return b, extraRoutes, nil
}

func buildSources(
	rawList []map[string]any,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	logger *slog.Logger,
) ([]source.Source, error) {
	out := make([]source.Source, 0, len(rawList))
	for i, raw := range rawList {
		src, err := source.BuildSource(raw, pool, m, signalUpdate, logger)
		if err != nil {
			return nil, fmt.Errorf("source[%d]: %w", i, err)
		}
		out = append(out, src)
	}
	return out, nil
}
