package register

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/thinker0/aurproxy-go/internal/source"
)

// Registrar registers or synchronizes aurproxy instances with an upstream cloud LB/DNS service.
type Registrar interface {
	Add(ctx context.Context) error
	Remove(ctx context.Context) error
	Check(ctx context.Context) (bool, string)
	Synchronize(ctx context.Context, write bool) error
}

// Factory constructs a Registrar for a registered class alias.
type Factory func(ctx context.Context, args map[string]string, src source.Source, logger *slog.Logger) (Registrar, error)

var (
	regMu     sync.RWMutex
	providers = map[string]Factory{}
)

// RegisterProvider registers a Registrar Factory under one or more case-insensitive aliases.
func RegisterProvider(aliases []string, factory Factory) {
	regMu.Lock()
	defer regMu.Unlock()
	for _, alias := range aliases {
		providers[strings.ToLower(strings.TrimSpace(alias))] = factory
	}
}

func init() {
	RegisterProvider([]string{
		"tellapart.aurproxy.register.base.NoOpRegisterer",
		"NoOpRegisterer",
		"noop",
	}, func(context.Context, map[string]string, source.Source, *slog.Logger) (Registrar, error) {
		return NoOpRegistrar{}, nil
	})
}

// NoOpRegistrar performs no operations.
type NoOpRegistrar struct{}

func (NoOpRegistrar) Add(context.Context) error               { return nil }
func (NoOpRegistrar) Remove(context.Context) error            { return nil }
func (NoOpRegistrar) Check(context.Context) (bool, string)    { return true, "OK" }
func (NoOpRegistrar) Synchronize(context.Context, bool) error { return nil }

// ParseCLIArgs parses repeated "key=value" CLI strings into a map without leaking secret values in errors.
func ParseCLIArgs(raw []string) (map[string]string, error) {
	out := make(map[string]string, len(raw))
	for i, kv := range raw {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid key=value arg at index %d (missing '=' or empty key)", i)
		}
		out[strings.TrimSpace(k)] = v
	}
	return out, nil
}

// Build constructs a Registrar from a legacy Python class path or short alias.
func Build(
	ctx context.Context,
	className string,
	args map[string]string,
	src source.Source,
	logger *slog.Logger,
) (Registrar, error) {
	if logger == nil {
		logger = slog.Default()
	}
	key := strings.ToLower(strings.TrimSpace(className))
	regMu.RLock()
	factory, ok := providers[key]
	regMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unsupported registration_class %q", className)
	}
	return factory(ctx, args, src, logger)
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
