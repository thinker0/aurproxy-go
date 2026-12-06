package share

import (
	"context"
	"strconv"

	"github.com/thinker0/aurproxy-go/internal/config"
)

// Calculator aggregates multiple ShareAdjusters for a single endpoint by multiplying their shares.
type Calculator struct {
	endpoint  config.SourceEndpoint
	adjusters []Adjuster
}

// NewCalculator instantiates all adjusters from factories for endpoint.
func NewCalculator(endpoint config.SourceEndpoint, factories []Factory, signalUpdate func()) *Calculator {
	adjusters := make([]Adjuster, 0, len(factories))
	for _, f := range factories {
		adjusters = append(adjusters, f(endpoint, signalUpdate))
	}
	return &Calculator{
		endpoint:  endpoint,
		adjusters: adjusters,
	}
}

// Start starts all configured adjusters.
func (c *Calculator) Start(ctx context.Context) {
	for _, a := range c.adjusters {
		a.Start(ctx)
	}
}

// Stop stops all configured adjusters.
func (c *Calculator) Stop() {
	for _, a := range c.adjusters {
		a.Stop()
	}
}

// AuditableShare multiplies the base share (endpoint.Share if set, else 1.0) with every adjuster's share.
func (c *Calculator) AuditableShare() (float64, config.AuditItem) {
	base := 1.0
	baseStr := "1.0"
	if c.endpoint.Share != nil {
		base = *c.endpoint.Share
		if base < 0 {
			base = 0
		} else if base > 1 {
			base = 1
		}
		baseStr = strconv.FormatFloat(base, 'f', -1, 64)
	}
	total := base
	audits := make([]config.AuditItem, 0, len(c.adjusters)+1)
	audits = append(audits, config.AuditItem{Name: "base", Value: baseStr})
	for _, a := range c.adjusters {
		s, item := a.AuditableShare()
		total *= s
		audits = append(audits, item)
	}
	return total, config.AuditItem{
		Name:  "share",
		Value: []any{total, audits},
	}
}
