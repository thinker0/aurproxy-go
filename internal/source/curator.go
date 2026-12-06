package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

type curatorInstanceJSON struct {
	Address *string `json:"address"`
	Port    any     `json:"port"`
}

// ParseCuratorInstance parses an Apache Curator Service Discovery JSON znode.
func ParseCuratorInstance(name string, data []byte) (*config.SourceEndpoint, error) {
	var raw curatorInstanceJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if raw.Address == nil {
		return nil, fmt.Errorf("expected `address` in curator instance %s", name)
	}
	if err := config.ValidateHost(*raw.Address); err != nil {
		return nil, fmt.Errorf("invalid `address` in curator instance %s: %w", name, err)
	}
	if raw.Port == nil {
		return nil, fmt.Errorf("expected `port` in curator instance %s", name)
	}
	port, err := config.ToInt(raw.Port)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid `port` in curator instance %s: %v", name, raw.Port)
	}
	return &config.SourceEndpoint{
		Host:    *raw.Address,
		Port:    port,
		Context: map[string]any{"port_map": map[string]int{}},
	}, nil
}

// CuratorSource watches an Apache Curator Service Discovery path via shared zkwatch.Watcher.
type CuratorSource struct {
	*BaseSource
	zkPath    string
	zkServers string
	pool      *zkwatch.Pool
	metrics   *metrics.Metrics
	logger    *slog.Logger

	mu      sync.Mutex
	started bool
	watcher *zkwatch.Watcher
}

// NewCuratorSource constructs a CuratorServiceDiscoverySource.
func NewCuratorSource(
	raw map[string]any,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	factories []share.Factory,
	logger *slog.Logger,
) (*CuratorSource, error) {
	zkPath := config.ToString(raw["path"])
	if zkPath == "" {
		return nil, fmt.Errorf("'path' required on CuratorServiceDiscoverySource")
	}
	zkServers := config.ToString(raw["zk_servers"])
	if zkServers == "" {
		return nil, fmt.Errorf("'zk_servers' required on CuratorServiceDiscoverySource")
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &CuratorSource{
		zkPath:    zkPath,
		zkServers: zkServers,
		pool:      pool,
		metrics:   m,
		logger:    logger,
	}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

// Slug matches Python CuratorServiceDiscoverySource.slug.
func (s *CuratorSource) Slug() string {
	return config.Slugify(fmt.Sprintf("%s__%s", s.zkPath, s.zkServers))
}

// Start connects via Pool and watches the Curator ZK path.
func (s *CuratorSource) Start(ctx context.Context) error {
	if s.pool == nil {
		return fmt.Errorf("zkwatch pool is nil on CuratorServiceDiscoverySource")
	}
	client, err := s.pool.Get(ctx, s.zkServers)
	if err != nil {
		return err
	}
	return s.StartWithClient(ctx, client)
}

// StartWithClient starts watching with an explicit zkwatch.Client.
func (s *CuratorSource) StartWithClient(ctx context.Context, client zkwatch.Client) error {
	const srcType = "curatorservicediscoverysource"
	if s.metrics != nil {
		s.metrics.SourceDiscoveryStarted.WithLabelValues(srcType).Inc()
	}
	watcher := zkwatch.NewWatcher(zkwatch.WatcherConfig{
		Client: client,
		Path:   s.zkPath,
		Parse: func(child string, data []byte) (any, error) {
			return ParseCuratorInstance(child, data)
		},
		OnJoin: func(_ string, member any) {
			if s.metrics != nil {
				s.metrics.SourceDiscoveryJoined.WithLabelValues(srcType).Inc()
			}
			s.Add(*member.(*config.SourceEndpoint))
		},
		OnLeave: func(_ string, member any) {
			if s.metrics != nil {
				s.metrics.SourceDiscoveryLeft.WithLabelValues(srcType).Inc()
			}
			s.Remove(*member.(*config.SourceEndpoint))
		},
		OnWatchBegin: func() {
			if s.metrics != nil {
				s.metrics.ServerSetWatchBegin.Inc()
			}
		},
		OnWatchRestart: func() {
			if s.metrics != nil {
				s.metrics.ServerSetWatchRestart.Inc()
			}
		},
		OnParseError: func(string, error) {
			if s.metrics != nil {
				s.metrics.ServerSetMemberParseError.Inc()
			}
		},
		OnError: func(error) {
			if s.metrics != nil {
				s.metrics.ServerSetNotificationError.Inc()
			}
		},
		Logger: s.logger,
	})

	s.mu.Lock()
	old := s.watcher
	s.watcher = watcher
	s.started = true
	if old != nil {
		old.Stop()
	}
	err := watcher.Start(ctx)
	if err != nil {
		s.watcher = nil
		s.started = false
	}
	s.mu.Unlock()
	return err
}

// Stop stops the watcher and clears endpoints.
func (s *CuratorSource) Stop() {
	s.mu.Lock()
	wasStarted := s.started
	s.started = false
	w := s.watcher
	s.watcher = nil
	if w != nil {
		w.Stop()
	}
	s.Clear()
	s.mu.Unlock()

	if wasStarted && s.metrics != nil {
		s.metrics.SourceDiscoveryStopped.WithLabelValues("curatorservicediscoverysource").Inc()
	}
}
