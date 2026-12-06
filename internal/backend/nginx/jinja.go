package nginx

import (
	"fmt"

	"github.com/nikolalohinski/gonja/v2"
	gonjaexec "github.com/nikolalohinski/gonja/v2/exec"
	"github.com/thinker0/aurproxy-go/internal/config"
)

func parseJinjaTemplate(body string) (*gonjaexec.Template, error) {
	return gonja.FromString(body)
}

func executeJinjaTemplate(tmpl *gonjaexec.Template, data TemplateData) (string, error) {
	ctx := gonjaexec.NewContext(buildJinjaContext(data))
	out, err := tmpl.ExecuteToString(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to execute jinja2 nginx template: %w", err)
	}
	return out, nil
}

// buildJinjaContext maps Go TemplateData into the snake_case Python aurproxy
// Jinja2 context schema (context, stats_port, nginx_pid_path, http_servers, stream_servers).
func buildJinjaContext(data TemplateData) map[string]any {
	httpServers := make([]map[string]any, 0, len(data.HTTPServers))
	for _, srv := range data.HTTPServers {
		httpServers = append(httpServers, serverViewToJinja(srv))
	}
	streamServers := make([]map[string]any, 0, len(data.StreamServers))
	for _, srv := range data.StreamServers {
		streamServers = append(streamServers, serverViewToJinja(srv))
	}
	return map[string]any{
		"context":        normalizeJinjaMap(data.Context),
		"stats_port":     data.StatsPort,
		"nginx_pid_path": data.NginxPIDPath,
		"http_servers":   httpServers,
		"stream_servers": streamServers,
	}
}

func serverViewToJinja(srv ServerView) map[string]any {
	ports := make([]map[string]any, 0, len(srv.Ports))
	for _, p := range srv.Ports {
		ports = append(ports, map[string]any{
			"port":    p.Port,
			"use_ssl": p.UseSSL,
		})
	}
	routes := make([]map[string]any, 0, len(srv.Routes))
	for _, r := range srv.Routes {
		routes = append(routes, map[string]any{
			"slug":                       r.Slug,
			"locations":                  r.Locations,
			"protocol":                   r.Protocol,
			"route_path":                 r.RoutePath,
			"proxy_pass_path":            r.RoutePath,
			"empty_endpoint_status_code": r.EmptyEndpointStatusCode,
			"context":                    normalizeJinjaMap(r.Context),
			"endpoints":                  endpointsToJinja(r.Endpoints),
		})
	}
	streams := make([]map[string]any, 0, len(srv.Streams))
	for _, st := range srv.Streams {
		streams = append(streams, map[string]any{
			"slug":      st.Slug,
			"endpoints": endpointsToJinja(st.Endpoints),
		})
	}
	hosts := srv.Hosts
	if hosts == nil {
		hosts = []string{}
	}
	return map[string]any{
		"slug":              srv.Slug,
		"hosts":             hosts,
		"ports":             ports,
		"use_ssl":           srv.UseSSL,
		"healthcheck_route": srv.HealthcheckRoute,
		"context":           normalizeJinjaMap(srv.Context),
		"routes":            routes,
		"streams":           streams,
	}
}

func endpointsToJinja(eps []config.ProxyEndpoint) []map[string]any {
	out := make([]map[string]any, 0, len(eps))
	for _, ep := range eps {
		auditRendered := ep.Audit.Render()
		out = append(out, map[string]any{
			"host":    config.FormatNginxHost(ep.Host),
			"port":    ep.Port,
			"weight":  ep.Weight,
			"context": normalizeJinjaMap(ep.Context),
			"audit": map[string]any{
				"render": func() string { return auditRendered },
			},
		})
	}
	return out
}

func normalizeJinjaMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = normalizeJinjaValue(v)
	}
	return out
}

func normalizeJinjaValue(v any) any {
	switch x := v.(type) {
	case float64:
		if x == float64(int64(x)) {
			return int64(x)
		}
		return x
	case map[string]any:
		return normalizeJinjaMap(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeJinjaValue(item)
		}
		return out
	default:
		return v
	}
}
