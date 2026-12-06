package source

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/share"
)

// Significance scales [0,1] float weights to non-negative Nginx integer weights.
const Significance = 10000

// GroupManager manages primary and overflow Sources, per-endpoint ShareCalculators,
// weight adjustment grace periods, and normalized integer weights.
type GroupManager struct {
	sources              []Source
	overflowSources      []Source
	overflowThresholdPct *int
	signalUpdate         func()
	logger               *slog.Logger
	nowFn                func() time.Time

	mu                    sync.RWMutex
	runCtx                context.Context
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
	weightAdjustmentStart *time.Time
	calcs                 map[string]map[string]*share.Calculator
}

func sourceKey(s Source) string {
	return fmt.Sprintf("%p", s)
}

// NewGroupManager constructs a GroupManager and attaches add/remove callbacks to all sources.
func NewGroupManager(
	sources []Source,
	overflowSources []Source,
	overflowThresholdPct *int,
	signalUpdate func(),
	logger *slog.Logger,
) (*GroupManager, error) {
	if signalUpdate == nil {
		return nil, fmt.Errorf("signalUpdate callback is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	gm := &GroupManager{
		sources:              sources,
		overflowSources:      overflowSources,
		overflowThresholdPct: overflowThresholdPct,
		signalUpdate:         signalUpdate,
		logger:               logger,
		nowFn:                time.Now,
		calcs:                make(map[string]map[string]*share.Calculator),
	}
	for _, s := range sources {
		s.RegisterOnAdd(gm.onAddEndpoint)
		s.RegisterOnRemove(gm.onRemoveEndpoint)
	}
	for _, s := range overflowSources {
		s.RegisterOnAdd(gm.onAddEndpoint)
		s.RegisterOnRemove(gm.onRemoveEndpoint)
	}
	return gm, nil
}

// Slug matches Python SourceGroupManager.slug (sha256 of "__"-joined primary source slugs).
func (gm *GroupManager) Slug() string {
	slugs := make([]string, len(gm.sources))
	for i, s := range gm.sources {
		slugs[i] = s.Slug()
	}
	return config.SourceGroupSlug(slugs)
}

// Start starts all primary and overflow sources and schedules the post-grace-period update trigger.
func (gm *GroupManager) Start(ctx context.Context, weightAdjustmentStart *time.Time) error {
	gm.Stop()

	runCtx, cancel := context.WithCancel(ctx)
	gm.mu.Lock()
	gm.runCtx = runCtx
	gm.cancel = cancel
	gm.weightAdjustmentStart = weightAdjustmentStart
	gm.mu.Unlock()

	if weightAdjustmentStart != nil {
		now := gm.nowFn()
		if now.Before(*weightAdjustmentStart) {
			wait := weightAdjustmentStart.Sub(now) + time.Second
			gm.wg.Add(1)
			go func() {
				defer gm.wg.Done()
				timer := time.NewTimer(wait)
				defer timer.Stop()
				select {
				case <-runCtx.Done():
					return
				case <-timer.C:
					gm.signalUpdate()
				}
			}()
		}
	}

	for _, s := range gm.sources {
		if err := s.Start(runCtx); err != nil {
			gm.Stop()
			return err
		}
	}
	for _, s := range gm.overflowSources {
		if err := s.Start(runCtx); err != nil {
			gm.Stop()
			return err
		}
	}
	return nil
}

// Stop stops all sources and cancels every active ShareCalculator without holding gm.mu across I/O.
func (gm *GroupManager) Stop() {
	gm.mu.Lock()
	cancel := gm.cancel
	gm.cancel = nil
	gm.runCtx = nil
	gm.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	gm.wg.Wait()

	for _, s := range gm.sources {
		s.Stop()
	}
	for _, s := range gm.overflowSources {
		s.Stop()
	}

	gm.mu.Lock()
	var toStop []*share.Calculator
	for srcKey, epMap := range gm.calcs {
		for k, calc := range epMap {
			toStop = append(toStop, calc)
			delete(epMap, k)
		}
		delete(gm.calcs, srcKey)
	}
	gm.mu.Unlock()

	for _, calc := range toStop {
		calc.Stop()
	}
}

func (gm *GroupManager) onAddEndpoint(src Source, ep config.SourceEndpoint) {
	calc := share.NewCalculator(ep, src.ShareAdjusterFactories(), gm.signalUpdate)
	sKey := sourceKey(src)

	gm.mu.Lock()
	ctx := gm.runCtx
	if ctx == nil || ctx.Err() != nil {
		gm.mu.Unlock()
		return
	}
	if gm.calcs[sKey] == nil {
		gm.calcs[sKey] = make(map[string]*share.Calculator)
	}
	oldCalc := gm.calcs[sKey][ep.Key()]
	gm.calcs[sKey][ep.Key()] = calc
	gm.mu.Unlock()

	if oldCalc != nil {
		oldCalc.Stop()
	}
	calc.Start(ctx)
}

func (gm *GroupManager) onRemoveEndpoint(src Source, ep config.SourceEndpoint) {
	sKey := sourceKey(src)
	gm.mu.Lock()
	var calc *share.Calculator
	if epMap, ok := gm.calcs[sKey]; ok {
		calc = epMap[ep.Key()]
		delete(epMap, ep.Key())
	}
	gm.mu.Unlock()

	if calc != nil {
		calc.Stop()
	}
}

func (gm *GroupManager) shouldAdjustWeight() bool {
	gm.mu.RLock()
	start := gm.weightAdjustmentStart
	gm.mu.RUnlock()
	if start == nil {
		return false
	}
	return !gm.nowFn().Before(*start)
}

// Endpoints computes the current slice of ProxyEndpoints with weights and audit traces.
func (gm *GroupManager) Endpoints() []config.ProxyEndpoint {
	if gm.shouldAdjustWeight() {
		return gm.generateNormalizedWeightEndpoints()
	}
	return gm.getUnadjustedEndpoints()
}

func (gm *GroupManager) getUnadjustedEndpoints() []config.ProxyEndpoint {
	gm.mu.RLock()
	start := gm.weightAdjustmentStart
	gm.mu.RUnlock()

	auditMsg := "Weight adjustment delayed."
	if start != nil {
		auditMsg = fmt.Sprintf("%s Starting: %s.", auditMsg, start.Format(time.RFC3339))
	}
	audit := config.AuditItem{Name: "audit", Value: auditMsg}

	var eps []config.ProxyEndpoint
	for _, s := range gm.sources {
		for _, ep := range s.Endpoints() {
			eps = append(eps, config.ProxyEndpoint{
				Host:    ep.Host,
				Port:    ep.Port,
				Weight:  Significance,
				Audit:   audit,
				Context: ep.Context,
			})
		}
	}

	oweight := 0
	if len(eps) == 0 {
		oweight = 1
	}
	oaudit := config.AuditItem{Name: "audit", Value: "Overflow endpoint."}
	for _, os := range gm.overflowSources {
		for _, oep := range os.Endpoints() {
			eps = append(eps, config.ProxyEndpoint{
				Host:    oep.Host,
				Port:    oep.Port,
				Weight:  oweight,
				Audit:   oaudit,
				Context: oep.Context,
			})
		}
	}
	return eps
}

func (gm *GroupManager) generateNormalizedWeightEndpoints() []config.ProxyEndpoint {
	var eps []config.ShareEndpoint
	for _, s := range gm.sources {
		eps = append(eps, gm.getEndpointsWithShares(s)...)
	}
	var oeps []config.ShareEndpoint
	for _, s := range gm.overflowSources {
		oeps = append(oeps, gm.getEndpointsWithShares(s)...)
	}

	var sumShares float64
	for i := range eps {
		if eps[i].Share < 0 {
			eps[i].Share = 0
		} else if eps[i].Share > 1 {
			eps[i].Share = 1
		}
		sumShares += eps[i].Share
	}
	for i := range oeps {
		if oeps[i].Share < 0 {
			oeps[i].Share = 0
		} else if oeps[i].Share > 1 {
			oeps[i].Share = 1
		}
	}

	var threshold float64
	hasThreshold := false
	if gm.overflowThresholdPct != nil && *gm.overflowThresholdPct > 0 {
		threshold = float64(*gm.overflowThresholdPct) / 100.0
		hasThreshold = true
	}

	epsFactor, oepsFactor := normalizationFactors(sumShares, len(eps), threshold, hasThreshold)
	normEps := normalizeEndpoints(eps, epsFactor)
	normOeps := normalizeEndpoints(oeps, oepsFactor)
	return append(normEps, normOeps...)
}

func (gm *GroupManager) getEndpointsWithShares(src Source) []config.ShareEndpoint {
	srcEps := src.Endpoints()
	sKey := sourceKey(src)
	out := make([]config.ShareEndpoint, 0, len(srcEps))
	for _, ep := range srcEps {
		gm.mu.RLock()
		var calc *share.Calculator
		if epMap, ok := gm.calcs[sKey]; ok {
			calc = epMap[ep.Key()]
		}
		gm.mu.RUnlock()

		var shareVal float64
		var audit config.AuditItem
		if calc != nil {
			shareVal, audit = calc.AuditableShare()
		} else {
			shareVal = 1.0
			if ep.Share != nil {
				shareVal = *ep.Share
			}
			audit = config.AuditItem{Name: "share", Value: []any{shareVal, []config.AuditItem{{Name: "base", Value: fmt.Sprintf("%g", shareVal)}}}}
		}
		out = append(out, config.ShareEndpoint{
			Host:    ep.Host,
			Port:    ep.Port,
			Share:   shareVal,
			Audit:   audit,
			Context: ep.Context,
		})
	}
	return out
}

func normalizationFactors(endpointSum float64, endpointCount int, overflowThreshold float64, hasThreshold bool) (float64, float64) {
	epsNormFactor := 1.0
	if endpointCount > 0 {
		epsNormFactor = endpointSum / float64(endpointCount)
	}
	oepsNormFactor := 1.0
	if endpointCount > 0 {
		oepsNormFactor = 0.0
	}
	if hasThreshold && epsNormFactor < overflowThreshold {
		oepsNormFactor = (1.0 - overflowThreshold) * epsNormFactor
	}
	return epsNormFactor, oepsNormFactor
}

func normalizeEndpoints(endpoints []config.ShareEndpoint, normFactor float64) []config.ProxyEndpoint {
	out := make([]config.ProxyEndpoint, 0, len(endpoints))
	for _, ep := range endpoints {
		normWeight := ep.Share * normFactor
		normAudit := config.AuditItem{
			Name:  "nrm_wgt",
			Value: fmt.Sprintf("%g * %g => %g", ep.Share, normFactor, normWeight),
		}
		adjWeight := int(normWeight * float64(Significance))
		adjAudit := config.AuditItem{
			Name:  "nrm_adj_wgt",
			Value: fmt.Sprintf("%g * %d => %d", normWeight, Significance, adjWeight),
		}
		audit := config.AuditItem{
			Name:  "audit",
			Value: []config.AuditItem{ep.Audit, normAudit, adjAudit},
		}
		out = append(out, config.ProxyEndpoint{
			Host:    ep.Host,
			Port:    ep.Port,
			Weight:  adjWeight,
			Audit:   audit,
			Context: ep.Context,
		})
	}
	return out
}
