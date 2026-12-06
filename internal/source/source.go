package source

import (
	"context"
	"log/slog"
	"sort"
	"sync"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/share"
)

// EndpointCallback is called when a Source adds or removes an endpoint.
type EndpointCallback func(src Source, ep config.SourceEndpoint)

// Source discovers backend endpoints and notifies listeners on changes.
type Source interface {
	Slug() string
	Endpoints() []config.SourceEndpoint
	ShareAdjusterFactories() []share.Factory
	RegisterOnAdd(fn EndpointCallback)
	RegisterOnRemove(fn EndpointCallback)
	Start(ctx context.Context) error
	Stop()
}

type endpointEntry struct {
	ep    config.SourceEndpoint
	count int
}

// BaseSource provides thread-safe, reference-counted endpoint tracking and callback dispatch.
// Reference counting prevents overlapping ZK znodes with the same host:port from prematurely
// removing a live backend when the older znode expires.
type BaseSource struct {
	self         Source
	signalUpdate func()
	factories    []share.Factory
	logger       *slog.Logger

	mu        sync.RWMutex
	endpoints map[string]*endpointEntry
	onAdd     []EndpointCallback
	onRemove  []EndpointCallback
}

// NewBaseSource initializes a BaseSource.
func NewBaseSource(self Source, signalUpdate func(), factories []share.Factory, logger *slog.Logger) *BaseSource {
	if logger == nil {
		logger = slog.Default()
	}
	return &BaseSource{
		self:         self,
		signalUpdate: signalUpdate,
		factories:    factories,
		logger:       logger,
		endpoints:    make(map[string]*endpointEntry),
	}
}

// Endpoints returns a deterministically sorted snapshot of current endpoints.
func (b *BaseSource) Endpoints() []config.SourceEndpoint {
	b.mu.RLock()
	out := make([]config.SourceEndpoint, 0, len(b.endpoints))
	for _, entry := range b.endpoints {
		out = append(out, entry.ep)
	}
	b.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Host != out[j].Host {
			return out[i].Host < out[j].Host
		}
		return out[i].Port < out[j].Port
	})
	return out
}

// ShareAdjusterFactories returns configured share adjuster factories.
func (b *BaseSource) ShareAdjusterFactories() []share.Factory {
	return b.factories
}

// RegisterOnAdd registers a callback invoked whenever a distinct endpoint is added.
func (b *BaseSource) RegisterOnAdd(fn EndpointCallback) {
	b.mu.Lock()
	b.onAdd = append(b.onAdd, fn)
	b.mu.Unlock()
}

// RegisterOnRemove registers a callback invoked whenever an endpoint's refcount reaches 0.
func (b *BaseSource) RegisterOnRemove(fn EndpointCallback) {
	b.mu.Lock()
	b.onRemove = append(b.onRemove, fn)
	b.mu.Unlock()
}

// Add registers an endpoint (incrementing refcount if already present) and fires callbacks on 0->1.
func (b *BaseSource) Add(ep config.SourceEndpoint) {
	key := ep.Key()
	b.mu.Lock()
	if entry, exists := b.endpoints[key]; exists {
		entry.count++
		entry.ep = ep
		count := entry.count
		b.mu.Unlock()
		b.logger.Debug("endpoint already known, incremented refcount", "endpoint", key, "count", count)
		return
	}
	b.endpoints[key] = &endpointEntry{ep: ep, count: 1}
	cbs := make([]EndpointCallback, len(b.onAdd))
	copy(cbs, b.onAdd)
	b.mu.Unlock()

	b.logger.Info("adding endpoint", "host", ep.Host, "port", ep.Port)
	for _, cb := range cbs {
		cb(b.self, ep)
	}
	if b.signalUpdate != nil {
		b.signalUpdate()
	}
}

// Remove decrements an endpoint's refcount and fires remove callbacks when refcount hits 0.
func (b *BaseSource) Remove(ep config.SourceEndpoint) {
	key := ep.Key()
	b.mu.Lock()
	entry, exists := b.endpoints[key]
	if !exists {
		b.mu.Unlock()
		b.logger.Debug("endpoint not known", "endpoint", key)
		return
	}
	if entry.count > 1 {
		entry.count--
		count := entry.count
		b.mu.Unlock()
		b.logger.Debug("endpoint still referenced, decremented refcount", "endpoint", key, "count", count)
		return
	}
	removed := entry.ep
	delete(b.endpoints, key)
	cbs := make([]EndpointCallback, len(b.onRemove))
	copy(cbs, b.onRemove)
	b.mu.Unlock()

	b.logger.Info("removing endpoint", "host", removed.Host, "port", removed.Port)
	for _, cb := range cbs {
		cb(b.self, removed)
	}
	if b.signalUpdate != nil {
		b.signalUpdate()
	}
}

// Clear forcibly removes all tracked endpoints regardless of refcount.
func (b *BaseSource) Clear() {
	b.mu.Lock()
	if len(b.endpoints) == 0 {
		b.mu.Unlock()
		return
	}
	removed := make([]config.SourceEndpoint, 0, len(b.endpoints))
	for k, entry := range b.endpoints {
		removed = append(removed, entry.ep)
		delete(b.endpoints, k)
	}
	cbs := make([]EndpointCallback, len(b.onRemove))
	copy(cbs, b.onRemove)
	b.mu.Unlock()

	for _, ep := range removed {
		for _, cb := range cbs {
			cb(b.self, ep)
		}
	}
	if b.signalUpdate != nil {
		b.signalUpdate()
	}
}
