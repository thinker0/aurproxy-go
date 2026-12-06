package lifecycle

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
)

// ShutdownHandler is invoked during graceful shutdown (LIFO order).
type ShutdownHandler func()

// HealthCheckHandler checks a subsystem's health.
type HealthCheckHandler func(ctx context.Context) (bool, string)

// Manager manages shutdown hooks and health checks safely across goroutines.
type Manager struct {
	mu           sync.RWMutex
	shutdownFns  []ShutdownHandler
	healthChecks []HealthCheckHandler
	shutdownOnce sync.Once
	shuttingDown atomic.Bool
	logger       *slog.Logger
}

// NewManager creates a new lifecycle Manager.
func NewManager(logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{logger: logger}
}

// RegisterShutdown adds a shutdown hook.
func (m *Manager) RegisterShutdown(fn ShutdownHandler) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shutdownFns = append(m.shutdownFns, fn)
}

// RegisterHealthCheck adds a health check handler.
func (m *Manager) RegisterHealthCheck(fn HealthCheckHandler) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.healthChecks = append(m.healthChecks, fn)
}

// IsShuttingDown returns true once ExecuteShutdown has been triggered.
func (m *Manager) IsShuttingDown() bool {
	return m.shuttingDown.Load()
}

// ExecuteShutdown executes registered shutdown handlers once in LIFO order.
func (m *Manager) ExecuteShutdown() {
	m.shutdownOnce.Do(func() {
		m.shuttingDown.Store(true)
		m.mu.RLock()
		fns := make([]ShutdownHandler, len(m.shutdownFns))
		copy(fns, m.shutdownFns)
		m.mu.RUnlock()

		for i := len(fns) - 1; i >= 0; i-- {
			func(fn ShutdownHandler) {
				defer func() {
					if r := recover(); r != nil {
						m.logger.Error("panic in shutdown handler", "panic", r)
					}
				}()
				fn()
			}(fns[i])
		}
	})
}

// CheckHealth executes all registered health checks and aggregates failures.
func (m *Manager) CheckHealth(ctx context.Context) (bool, string) {
	if m.shuttingDown.Load() {
		return false, "shutting down"
	}
	m.mu.RLock()
	checks := make([]HealthCheckHandler, len(m.healthChecks))
	copy(checks, m.healthChecks)
	m.mu.RUnlock()

	var failures []string
	for _, check := range checks {
		ok, msg := check(ctx)
		if !ok {
			failures = append(failures, msg)
		}
	}
	if len(failures) > 0 {
		return false, strings.Join(failures, "; ")
	}
	return true, "OK"
}
