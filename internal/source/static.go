package source

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/share"
)

// StaticSource serves a single static host:port endpoint.
type StaticSource struct {
	*BaseSource
	name     string
	endpoint config.SourceEndpoint
}

// NewStaticSource parses a StaticProxySource config map.
func NewStaticSource(raw map[string]any, signalUpdate func(), factories []share.Factory, logger *slog.Logger) (*StaticSource, error) {
	name := config.ToString(raw["name"])
	if name == "" {
		return nil, fmt.Errorf("\"name\" required on StaticProxySource")
	}
	host := config.ToString(raw["host"])
	if err := config.ValidateHost(host); err != nil {
		return nil, fmt.Errorf("invalid \"host\" on StaticProxySource: %w", err)
	}
	port, err := config.ToInt(raw["port"])
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("\"port\" required (1..65535) on StaticProxySource")
	}
	s := &StaticSource{
		name:     name,
		endpoint: config.SourceEndpoint{Host: host, Port: port},
	}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

func (s *StaticSource) Slug() string {
	return fmt.Sprintf("%s__%s__%d", s.name, s.endpoint.Host, s.endpoint.Port)
}

func (s *StaticSource) Start(context.Context) error {
	s.Add(s.endpoint)
	return nil
}

func (s *StaticSource) Stop() {
	s.Remove(s.endpoint)
}

// StaticListSource serves a fixed list of endpoints from server_list.
type StaticListSource struct {
	*BaseSource
	items []config.SourceEndpoint
}

// NewStaticListSource parses a StaticListProxySource config map.
func NewStaticListSource(raw map[string]any, signalUpdate func(), factories []share.Factory, logger *slog.Logger) (*StaticListSource, error) {
	rawList, ok := raw["server_list"].([]any)
	if !ok || len(rawList) == 0 {
		return nil, fmt.Errorf("\"server_list\" required on StaticListProxySource")
	}
	cluster := config.ToString(raw["cluster"])
	role := config.ToString(raw["role"])
	env := config.ToString(raw["environment"])
	job := config.ToString(raw["job"])

	items := make([]config.SourceEndpoint, 0, len(rawList))
	for idx, entry := range rawList {
		m, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("server_list[%d] must be an object", idx)
		}
		host := config.ToString(m["host"])
		if err := config.ValidateHost(host); err != nil {
			return nil, fmt.Errorf("invalid \"host\" on StaticListProxySource: %w", err)
		}
		port, err := config.ToInt(m["port"])
		if err != nil || port < 1 || port > 65535 {
			return nil, fmt.Errorf("\"port\" required (1..65535) on StaticListProxySource")
		}
		shareVal := 1.0
		if sv, ok := m["share"]; ok && sv != nil {
			f, err := config.ToFloat64(sv)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f > 1 {
				return nil, fmt.Errorf("invalid \"share\" (%v) on StaticListProxySource: must be in [0, 1]", sv)
			}
			shareVal = f
		}
		items = append(items, config.SourceEndpoint{
			Host:  host,
			Port:  port,
			Share: &shareVal,
			Context: map[string]any{
				"source": fmt.Sprintf("%s.%s.%s.%s.%d", cluster, role, env, job, idx),
			},
		})
	}
	s := &StaticListSource{items: items}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

func (s *StaticListSource) Slug() string {
	parts := make([]string, len(s.items))
	for i, ep := range s.items {
		parts[i] = fmt.Sprintf("%s_%d", ep.Host, ep.Port)
	}
	return strings.Join(parts, "__")
}

func (s *StaticListSource) Start(context.Context) error {
	for _, ep := range s.items {
		s.Add(ep)
	}
	return nil
}

func (s *StaticListSource) Stop() {
	for _, ep := range s.items {
		s.Remove(ep)
	}
}
