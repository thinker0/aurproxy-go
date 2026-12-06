package source

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/share"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

const maxAPISourceBodyBytes = 1 << 20 // 1 MiB

// DefaultAPISourceWhitelist matches Python ApiSource _DEFAULT_SOURCE_WHITELIST.
var DefaultAPISourceWhitelist = []string{
	"tellapart.aurproxy.source.StaticProxySource",
	"tellapart.aurproxy.source.AuroraProxySource",
}

// RouteRegistrar is implemented by sources that expose management HTTP endpoints.
type RouteRegistrar interface {
	RegisterRoutes(mux *http.ServeMux)
}

type managedAPISource struct {
	name       string
	source     Source
	rawConfig  map[string]any
	expiration *time.Time
	timer      *time.Timer
}

// APISource exposes an HTTP API for dynamically adding/removing managed sources,
// matching Python tellapart.aurproxy.source.sources.api.ApiSource.
type APISource struct {
	*BaseSource
	name      string
	whitelist map[string]struct{}
	pool      *zkwatch.Pool
	metrics   *metrics.Metrics
	logger    *slog.Logger
	nowFn     func() time.Time

	mu      sync.RWMutex
	managed map[string]*managedAPISource
	runCtx  context.Context
	cancel  context.CancelFunc
}

// NewAPISource constructs an ApiSource from a config map.
func NewAPISource(
	raw map[string]any,
	pool *zkwatch.Pool,
	m *metrics.Metrics,
	signalUpdate func(),
	factories []share.Factory,
	logger *slog.Logger,
) (*APISource, error) {
	name := strings.TrimSpace(config.ToString(raw["name"]))
	if name == "" {
		return nil, fmt.Errorf("'name' required on ApiSource")
	}
	if strings.ContainsAny(name, "/ \t\r\n") {
		return nil, fmt.Errorf("invalid ApiSource name %q", name)
	}
	if logger == nil {
		logger = slog.Default()
	}

	wl := make(map[string]struct{})
	if rawWL, ok := raw["source_whitelist"]; ok && rawWL != nil {
		switch xs := rawWL.(type) {
		case []string:
			for _, item := range xs {
				wl[item] = struct{}{}
			}
		case []any:
			for _, item := range xs {
				if s := config.ToString(item); s != "" {
					wl[s] = struct{}{}
				}
			}
		default:
			return nil, fmt.Errorf("invalid source_whitelist on ApiSource: expected array")
		}
	} else {
		for _, item := range DefaultAPISourceWhitelist {
			wl[item] = struct{}{}
		}
	}

	s := &APISource{
		name:      name,
		whitelist: wl,
		pool:      pool,
		metrics:   m,
		logger:    logger,
		nowFn:     time.Now,
		managed:   make(map[string]*managedAPISource),
	}
	s.BaseSource = NewBaseSource(s, signalUpdate, factories, logger)
	return s, nil
}

// Slug returns the configured API source name.
func (s *APISource) Slug() string { return s.name }

// Start marks the ApiSource active.
func (s *APISource) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		return nil
	}
	s.runCtx, s.cancel = context.WithCancel(ctx)
	return nil
}

// Stop stops and removes all managed dynamic sources and cancels expiration timers.
func (s *APISource) Stop() {
	s.mu.Lock()
	cancel := s.cancel
	s.cancel = nil
	s.runCtx = nil
	names := make([]string, 0, len(s.managed))
	for k := range s.managed {
		names = append(names, k)
	}
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	for _, n := range names {
		s.deleteManagedSource(n)
	}
}

// RegisterRoutes mounts the Python-compatible dynamic source HTTP API onto mux:
//   - GET    /api/source/{name}/sources
//   - GET    /api/source/{name}/source/{source_name}/
//   - PUT    /api/source/{name}/source/{source_name}/
//   - DELETE /api/source/{name}/source/{source_name}/
func (s *APISource) RegisterRoutes(mux *http.ServeMux) {
	listPath := fmt.Sprintf("/api/source/%s/sources", s.name)
	itemPrefix := fmt.Sprintf("/api/source/%s/source/", s.name)

	mux.HandleFunc(listPath, s.handleList)
	mux.HandleFunc(itemPrefix, func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, itemPrefix)
		sourceName := strings.TrimSuffix(rest, "/")
		if sourceName == "" || strings.Contains(sourceName, "/") {
			writeJSONError(w, http.StatusNotFound, "invalid source name")
			return
		}
		switch r.Method {
		case http.MethodGet:
			s.handleGet(w, sourceName)
		case http.MethodPut:
			s.handlePut(w, r, sourceName)
		case http.MethodDelete:
			s.handleDelete(w, sourceName)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

func (s *APISource) handleList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	s.mu.RLock()
	names := make([]string, 0, len(s.managed))
	for k := range s.managed {
		names = append(names, k)
	}
	s.mu.RUnlock()
	sort.Strings(names)
	writeJSON(w, http.StatusOK, map[string]any{"sources": names})
}

func (s *APISource) handleGet(w http.ResponseWriter, sourceName string) {
	s.mu.RLock()
	ms, ok := s.managed[sourceName]
	var cfgCopy map[string]any
	var expStr any
	if ok {
		cfgCopy = ms.rawConfig
		if ms.expiration != nil {
			expStr = ms.expiration.Format(time.RFC3339Nano)
		}
	}
	s.mu.RUnlock()
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("Source %s doesn't exist", sourceName))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"source":     cfgCopy,
		"expiration": expStr,
	})
}

func (s *APISource) handleDelete(w http.ResponseWriter, sourceName string) {
	if !s.deleteManagedSource(sourceName) {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("Source %s doesn't exist", sourceName))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *APISource) handlePut(w http.ResponseWriter, r *http.Request, sourceName string) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxAPISourceBodyBytes+1))
	if err != nil || len(body) > maxAPISourceBodyBytes {
		writeJSONError(w, http.StatusBadRequest, "invalid or oversized request body")
		return
	}
	var payload struct {
		Source     map[string]any `json:"source"`
		Expiration *string        `json:"expiration"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.Source == nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload; 'source' object required")
		return
	}

	var expTime *time.Time
	if payload.Expiration != nil && strings.TrimSpace(*payload.Expiration) != "" {
		parsed, err := parseFlexibleExpiration(*payload.Expiration)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "Attempt to parse expiration failed!")
			return
		}
		if s.nowFn().Add(time.Minute).After(parsed) {
			writeJSONError(w, http.StatusBadRequest, "Expiration must occur at least 1 minute in the future!")
			return
		}
		expTime = &parsed
	}

	sourceClass := config.ToString(payload.Source["source_class"])
	if _, allowed := s.whitelist[sourceClass]; sourceClass == "" || !allowed {
		writeJSONError(w, http.StatusForbidden, fmt.Sprintf("Invalid source_class '%s'", sourceClass))
		return
	}

	child, err := BuildSource(payload.Source, s.pool, s.metrics, nil, s.logger)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	child.RegisterOnAdd(func(_ Source, ep config.SourceEndpoint) { s.Add(ep) })
	child.RegisterOnRemove(func(_ Source, ep config.SourceEndpoint) { s.Remove(ep) })

	existed := s.deleteManagedSource(sourceName)

	s.mu.Lock()
	ctx := s.runCtx
	if ctx == nil {
		ctx = context.Background()
	}
	ms := &managedAPISource{
		name:       sourceName,
		source:     child,
		rawConfig:  payload.Source,
		expiration: expTime,
	}
	if expTime != nil {
		delay := time.Until(*expTime)
		if delay < 0 {
			delay = 0
		}
		ms.timer = time.AfterFunc(delay, func() {
			s.logger.Info("expiring managed API source", "api", s.name, "source", sourceName)
			s.deleteManagedSource(sourceName)
		})
	}
	s.managed[sourceName] = ms
	s.mu.Unlock()

	if err := child.Start(ctx); err != nil {
		s.deleteManagedSource(sourceName)
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	status := http.StatusCreated
	if existed {
		status = http.StatusOK
	}
	writeJSON(w, status, payload.Source)
}

func (s *APISource) deleteManagedSource(sourceName string) bool {
	s.mu.Lock()
	ms, ok := s.managed[sourceName]
	if ok {
		delete(s.managed, sourceName)
	}
	s.mu.Unlock()
	if !ok {
		return false
	}
	if ms.timer != nil {
		ms.timer.Stop()
	}
	ms.source.Stop()
	return true
}

func parseFlexibleExpiration(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, raw, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported expiration format %q", raw)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"message": message})
}
