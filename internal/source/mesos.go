package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

type mesosMasterJSON struct {
	Hostname string `json:"hostname"`
	Port     any    `json:"port"`
}

// ParseMesosMasterMember parses a Mesos master json.info_* znode into a ServerSetMember.
func ParseMesosMasterMember(name string, data []byte) (*ServerSetMember, error) {
	var raw mesosMasterJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if err := config.ValidateHost(raw.Hostname); err != nil {
		return nil, fmt.Errorf("invalid hostname in mesos master node %s: %w", name, err)
	}
	port, err := config.ToInt(raw.Port)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid port in mesos master node %s: %v", name, raw.Port)
	}
	shard := 0
	return &ServerSetMember{
		Name:                name,
		ServiceEndpoint:     ServerSetEndpoint{Host: raw.Hostname, Port: port},
		AdditionalEndpoints: map[string]ServerSetEndpoint{},
		Shard:               &shard,
		Status:              "ALIVE",
	}, nil
}

// MesosMasterSource watches a Mesos master ZK leader-election directory (json.info_*)
// and exposes only the current active leader (lexicographically lowest znode name).
type MesosMasterSource struct {
	*BaseSource
	opts    ServerSetOptions
	pool    *zkwatch.Pool
	metrics *metrics.Metrics
	logger  *slog.Logger

	lifecycleMu   sync.Mutex
	mu            sync.Mutex
	started       bool
	watcher       *zkwatch.Watcher
	members       map[string]*ServerSetMember
	currentLeader *ServerSetMember
}

// NewMesosMasterSource constructs a MesosMasterProxySource.
func NewMesosMasterSource(
	raw map[string]any,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	factories []share.Factory,
	logger *slog.Logger,
) (*MesosMasterSource, error) {
	zkPath := config.ToString(raw["mesos_master_path"])
	if zkPath == "" {
		return nil, fmt.Errorf("'mesos_master_path' required on MesosMasterProxySource")
	}
	zkServers := config.ToString(raw["zk_servers"])
	if zkServers == "" {
		return nil, fmt.Errorf("'zk_servers' required on MesosMasterProxySource")
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &MesosMasterSource{
		opts: ServerSetOptions{
			Path:       zkPath,
			ZKServers:  zkServers,
			Endpoint:   config.ToString(raw["endpoint"]),
			Cluster:    config.ToString(raw["cluster"]),
			Role:       config.ToString(raw["role"]),
			Env:        config.ToString(raw["environment"]),
			Job:        config.ToString(raw["job"]),
			SourceType: "mesosmasterproxysource",
		},
		pool:    pool,
		metrics: m,
		logger:  logger,
		members: make(map[string]*ServerSetMember),
	}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

// Slug matches Python MesosMasterProxySource (inherits ServerSetSource.slug).
func (s *MesosMasterSource) Slug() string {
	epStr := s.opts.Endpoint
	if epStr == "" {
		epStr = "None"
	}
	return config.Slugify(fmt.Sprintf("%s__%s", s.opts.Path, epStr))
}

// Start connects to ZooKeeper via Pool and starts watching Mesos master election znodes.
func (s *MesosMasterSource) Start(ctx context.Context) error {
	if s.pool == nil {
		return fmt.Errorf("zkwatch pool is nil on MesosMasterProxySource")
	}
	client, err := s.pool.Get(ctx, s.opts.ZKServers)
	if err != nil {
		return err
	}
	return s.StartWithClient(ctx, client)
}

// StartWithClient starts watching using an explicit zkwatch.Client.
func (s *MesosMasterSource) StartWithClient(ctx context.Context, client zkwatch.Client) error {
	if s.metrics != nil {
		s.metrics.SourceDiscoveryStarted.WithLabelValues(s.opts.SourceType).Inc()
	}
	watcher := zkwatch.NewWatcher(zkwatch.WatcherConfig{
		Client: client,
		Path:   s.opts.Path,
		Filter: func(child string) bool { return strings.HasPrefix(child, "json.info_") },
		Parse: func(child string, data []byte) (any, error) {
			return ParseMesosMasterMember(child, data)
		},
		OnJoin: func(child string, member any) {
			s.onCandidateJoin(member.(*ServerSetMember))
		},
		OnLeave: func(child string, _ any) {
			s.onCandidateLeave(child)
		},
		OnReset: func() {
			s.onReset()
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

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	s.mu.Lock()
	old := s.watcher
	s.watcher = watcher
	s.started = true
	s.mu.Unlock()
	if old != nil {
		old.Stop()
	}
	if err := watcher.Start(ctx); err != nil {
		s.mu.Lock()
		s.watcher = nil
		s.started = false
		s.mu.Unlock()
		return err
	}
	return nil
}

// Stop stops the watcher and clears leader state.
func (s *MesosMasterSource) Stop() {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	s.mu.Lock()
	wasStarted := s.started
	s.started = false
	w := s.watcher
	s.watcher = nil
	s.mu.Unlock()
	if wasStarted && s.metrics != nil {
		s.metrics.SourceDiscoveryStopped.WithLabelValues(s.opts.SourceType).Inc()
	}
	if w != nil {
		w.Stop()
	}
	s.mu.Lock()
	s.members = make(map[string]*ServerSetMember)
	s.currentLeader = nil
	s.mu.Unlock()
	s.Clear()
}

func (s *MesosMasterSource) onCandidateJoin(m *ServerSetMember) {
	s.mu.Lock()
	s.members[m.Name] = m
	oldLeader, newLeader, changed := s.electLeaderLocked()
	s.mu.Unlock()

	if changed {
		s.applyLeaderChange(oldLeader, newLeader)
	}
}

func (s *MesosMasterSource) onReset() {
	s.mu.Lock()
	oldLeader := s.currentLeader
	s.members = make(map[string]*ServerSetMember)
	s.currentLeader = nil
	s.mu.Unlock()

	if oldLeader != nil {
		s.applyLeaderChange(oldLeader, nil)
	}
}

func (s *MesosMasterSource) onCandidateLeave(name string) {
	s.mu.Lock()
	delete(s.members, name)
	oldLeader, newLeader, changed := s.electLeaderLocked()
	s.mu.Unlock()

	if changed {
		s.applyLeaderChange(oldLeader, newLeader)
	}
}

func (s *MesosMasterSource) electLeaderLocked() (oldLeader, newLeader *ServerSetMember, changed bool) {
	var best *ServerSetMember
	if len(s.members) > 0 {
		names := make([]string, 0, len(s.members))
		for k := range s.members {
			names = append(names, k)
		}
		sort.Strings(names)
		best = s.members[names[0]]
	}

	if best == nil && s.currentLeader == nil {
		return nil, nil, false
	}
	if best != nil && s.currentLeader != nil && best.Name == s.currentLeader.Name {
		return nil, nil, false
	}
	oldLeader = s.currentLeader
	s.currentLeader = best // Fixes Python bug where currentLeader stayed non-nil when best == nil.
	return oldLeader, best, true
}

func (s *MesosMasterSource) applyLeaderChange(oldLeader, newLeader *ServerSetMember) {
	if oldLeader != nil {
		if s.metrics != nil {
			s.metrics.SourceDiscoveryLeft.WithLabelValues(s.opts.SourceType).Inc()
		}
		s.Remove(s.memberToEndpoint(oldLeader))
	}
	if newLeader != nil {
		if s.metrics != nil {
			s.metrics.SourceDiscoveryJoined.WithLabelValues(s.opts.SourceType).Inc()
		}
		s.Add(s.memberToEndpoint(newLeader))
	}
}

func (s *MesosMasterSource) memberToEndpoint(m *ServerSetMember) config.SourceEndpoint {
	var sourceLabel any
	if s.opts.Cluster != "" && s.opts.Role != "" && s.opts.Env != "" && s.opts.Job != "" {
		shard := 0
		if m.Shard != nil {
			shard = *m.Shard
		}
		sourceLabel = fmt.Sprintf("%s.%s.%s.%s.%d", s.opts.Cluster, s.opts.Role, s.opts.Env, s.opts.Job, shard)
	}
	return config.SourceEndpoint{
		Host: m.ServiceEndpoint.Host,
		Port: m.ServiceEndpoint.Port,
		Context: map[string]any{
			"port_map": map[string]int{},
			"source":   sourceLabel,
		},
	}
}
