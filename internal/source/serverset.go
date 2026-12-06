package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

const (
	DefaultAnnouncerServerSetPath = "/aurora"
	DefaultAuroraSchedulerPath    = "/aurora/scheduler"
)

// ServerSetEndpoint matches a Twitter ServerSet endpoint JSON object.
type ServerSetEndpoint struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

// ServerSetMember represents a parsed Twitter ServerSet znode payload.
type ServerSetMember struct {
	Name                string
	ServiceEndpoint     ServerSetEndpoint
	AdditionalEndpoints map[string]ServerSetEndpoint
	Shard               *int
	Status              string
}

type serverSetJSON struct {
	ServiceEndpoint     *ServerSetEndpoint           `json:"serviceEndpoint"`
	AdditionalEndpoints map[string]ServerSetEndpoint `json:"additionalEndpoints"`
	Status              *string                      `json:"status"`
	Shard               any                          `json:"shard"`
}

// ParseServerSetMember parses a Twitter ServerSet JSON znode.
func ParseServerSetMember(name string, data []byte) (*ServerSetMember, error) {
	var raw serverSetJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if raw.AdditionalEndpoints == nil {
		return nil, fmt.Errorf("expected additionalEndpoints in member data")
	}
	if raw.ServiceEndpoint == nil || raw.ServiceEndpoint.Port < 1 || raw.ServiceEndpoint.Port > 65535 {
		return nil, fmt.Errorf("expected valid serviceEndpoint host/port in member data")
	}
	if err := config.ValidateHost(raw.ServiceEndpoint.Host); err != nil {
		return nil, fmt.Errorf("invalid serviceEndpoint host: %w", err)
	}
	validAddl := make(map[string]ServerSetEndpoint, len(raw.AdditionalEndpoints))
	for epName, ep := range raw.AdditionalEndpoints {
		if ep.Host != "" && ep.Port >= 1 && ep.Port <= 65535 {
			if err := config.ValidateHost(ep.Host); err == nil {
				validAddl[epName] = ep
			}
		}
	}
	if raw.Status == nil {
		return nil, fmt.Errorf("expected status in member data")
	}
	var shardPtr *int
	if raw.Shard != nil {
		if sv, err := config.ToInt(raw.Shard); err == nil {
			shardPtr = &sv
		}
	}
	return &ServerSetMember{
		Name:                name,
		ServiceEndpoint:     *raw.ServiceEndpoint,
		AdditionalEndpoints: validAddl,
		Shard:               shardPtr,
		Status:              *raw.Status,
	}, nil
}

// ServerSetOptions configures a ServerSetSource (and Aurora subclasses).
type ServerSetOptions struct {
	Path           string
	ZKServers      string
	Endpoint       string
	ZKMemberPrefix string
	Cluster        string
	Role           string
	Env            string
	Job            string
	SourceType     string
}

// ServerSetSource watches a ZooKeeper ServerSet path via zkwatch.Watcher.
type ServerSetSource struct {
	*BaseSource
	opts    ServerSetOptions
	pool    *zkwatch.Pool
	metrics *metrics.Metrics
	logger  *slog.Logger

	mu      sync.Mutex
	started bool
	watcher *zkwatch.Watcher
}

// NewServerSetSource constructs a ServerSetSource.
func NewServerSetSource(
	opts ServerSetOptions,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	factories []share.Factory,
	logger *slog.Logger,
) (*ServerSetSource, error) {
	if opts.Path == "" {
		return nil, fmt.Errorf("'path' required on ServerSetSource")
	}
	if opts.ZKServers == "" {
		return nil, fmt.Errorf("'zk_servers' required on ServerSetSource")
	}
	if opts.SourceType == "" {
		opts.SourceType = "serversetsource"
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &ServerSetSource{
		opts:    opts,
		pool:    pool,
		metrics: m,
		logger:  logger,
	}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

// NewAuroraSource constructs an AuroraProxySource (/announcer/role/env/job).
func NewAuroraSource(raw map[string]any, pool *zkwatch.Pool, m *metrics.Metrics, signalUpdate func(), factories []share.Factory, logger *slog.Logger) (*ServerSetSource, error) {
	role := config.ToString(raw["role"])
	env := config.ToString(raw["environment"])
	job := config.ToString(raw["job"])
	if role == "" || env == "" || job == "" {
		return nil, fmt.Errorf("'role', 'environment', and 'job' required on AuroraProxySource")
	}
	announcer := config.ToString(raw["announcer_serverset_path"])
	if announcer == "" {
		announcer = DefaultAnnouncerServerSetPath
	}
	zkPath := normalizeZKPath(fmt.Sprintf("/%s/%s/%s/%s", announcer, role, env, job))
	return NewServerSetSource(ServerSetOptions{
		Path:           zkPath,
		ZKServers:      config.ToString(raw["zk_servers"]),
		Endpoint:       config.ToString(raw["endpoint"]),
		ZKMemberPrefix: config.ToString(raw["zk_member_prefix"]),
		Cluster:        config.ToString(raw["cluster"]),
		Role:           role,
		Env:            env,
		Job:            job,
		SourceType:     "auroraproxysource",
	}, pool, m, signalUpdate, factories, logger)
}

// NewAuroraMasterSource constructs an AuroraMasterProxySource (default /aurora/scheduler).
func NewAuroraMasterSource(raw map[string]any, pool *zkwatch.Pool, m *metrics.Metrics, signalUpdate func(), factories []share.Factory, logger *slog.Logger) (*ServerSetSource, error) {
	zkPath := config.ToString(raw["aurora_master_path"])
	if zkPath == "" {
		zkPath = DefaultAuroraSchedulerPath
	}
	return NewServerSetSource(ServerSetOptions{
		Path:           zkPath,
		ZKServers:      config.ToString(raw["zk_servers"]),
		Endpoint:       config.ToString(raw["endpoint"]),
		ZKMemberPrefix: config.ToString(raw["zk_member_prefix"]),
		Cluster:        config.ToString(raw["cluster"]),
		Role:           config.ToString(raw["role"]),
		Env:            config.ToString(raw["environment"]),
		Job:            config.ToString(raw["job"]),
		SourceType:     "auroramasterproxysource",
	}, pool, m, signalUpdate, factories, logger)
}

// Slug matches Python ServerSetSource.slug: slugify("{path}__{endpoint}").
func (s *ServerSetSource) Slug() string {
	epStr := s.opts.Endpoint
	if epStr == "" {
		epStr = "None"
	}
	return config.Slugify(fmt.Sprintf("%s__%s", s.opts.Path, epStr))
}

// Start connects to ZooKeeper via Pool and starts watching the ServerSet path.
func (s *ServerSetSource) Start(ctx context.Context) error {
	if s.pool == nil {
		return fmt.Errorf("zkwatch pool is nil on ServerSetSource")
	}
	client, err := s.pool.Get(ctx, s.opts.ZKServers)
	if err != nil {
		return err
	}
	return s.StartWithClient(ctx, client)
}

// StartWithClient starts watching using an explicit zkwatch.Client (used by tests & Start).
func (s *ServerSetSource) StartWithClient(ctx context.Context, client zkwatch.Client) error {
	if s.metrics != nil {
		s.metrics.SourceDiscoveryStarted.WithLabelValues(s.opts.SourceType).Inc()
	}
	var filter func(string) bool
	if s.opts.ZKMemberPrefix != "" {
		prefix := s.opts.ZKMemberPrefix
		filter = func(name string) bool { return strings.HasPrefix(name, prefix) }
	}
	watcher := zkwatch.NewWatcher(zkwatch.WatcherConfig{
		Client: client,
		Path:   s.opts.Path,
		Filter: filter,
		Parse: func(child string, data []byte) (any, error) {
			return ParseServerSetMember(child, data)
		},
		OnJoin: func(_ string, member any) {
			ep, ok := s.memberToEndpoint(member.(*ServerSetMember))
			if !ok {
				return
			}
			if s.metrics != nil {
				s.metrics.SourceDiscoveryJoined.WithLabelValues(s.opts.SourceType).Inc()
			}
			s.Add(ep)
		},
		OnLeave: func(_ string, member any) {
			ep, ok := s.memberToEndpoint(member.(*ServerSetMember))
			if !ok {
				return
			}
			if s.metrics != nil {
				s.metrics.SourceDiscoveryLeft.WithLabelValues(s.opts.SourceType).Inc()
			}
			s.Remove(ep)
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

// Stop stops the ZK watcher without closing the shared ZK connection.
func (s *ServerSetSource) Stop() {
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
		s.metrics.SourceDiscoveryStopped.WithLabelValues(s.opts.SourceType).Inc()
	}
}

func (s *ServerSetSource) memberToEndpoint(m *ServerSetMember) (config.SourceEndpoint, bool) {
	var ep ServerSetEndpoint
	if s.opts.Endpoint != "" {
		found, ok := m.AdditionalEndpoints[s.opts.Endpoint]
		if !ok {
			s.logger.Warn("named endpoint not found in serverset member",
				"path", s.opts.Path, "member", m.Name, "endpoint", s.opts.Endpoint)
			return config.SourceEndpoint{}, false
		}
		ep = found
	} else {
		ep = m.ServiceEndpoint
	}

	portMap := make(map[string]int, len(m.AdditionalEndpoints))
	for k, v := range m.AdditionalEndpoints {
		portMap[k] = v.Port
	}

	var sourceLabel any
	if s.opts.Cluster != "" && s.opts.Role != "" && s.opts.Env != "" && s.opts.Job != "" {
		shardStr := "None"
		if m.Shard != nil {
			shardStr = fmt.Sprintf("%d", *m.Shard)
		}
		sourceLabel = fmt.Sprintf("%s.%s.%s.%s.%s", s.opts.Cluster, s.opts.Role, s.opts.Env, s.opts.Job, shardStr)
	}

	return config.SourceEndpoint{
		Host: ep.Host,
		Port: ep.Port,
		Context: map[string]any{
			"port_map": portMap,
			"source":   sourceLabel,
		},
	}, true
}

func normalizeZKPath(p string) string {
	for strings.Contains(p, "//") {
		p = strings.ReplaceAll(p, "//", "/")
	}
	return p
}
