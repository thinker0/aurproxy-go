package azure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v6"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v6"
)

type targetKind int

const (
	kindLoadBalancer targetKind = iota
	kindAppGateway
)

// PoolRegistrar implements both AzureLbSelfRegisterer and AzureGatewaySelfRegisterer
// using shared NIC backend-pool upsert/drop logic.
type PoolRegistrar struct {
	clients         *Clients
	lbNames         []string
	kind            targetKind
	refreshInterval time.Duration
	logger          *slog.Logger
	nowFn           func() time.Time

	refreshSem  chan struct{} // Context-aware singleflight semaphore for Check()
	mu          sync.Mutex
	lastChecked time.Time
	lastResult  bool
}

// NewLBSelfRegistrar creates an Azure Load Balancer self-registrar.
func NewLBSelfRegistrar(clients *Clients, lbNames []string, logger *slog.Logger) (*PoolRegistrar, error) {
	return newPoolRegistrar(clients, lbNames, kindLoadBalancer, 0, logger)
}

// NewGatewaySelfRegistrar creates an Azure Application Gateway self-registrar with optional cached health checks.
func NewGatewaySelfRegistrar(clients *Clients, lbNames []string, refreshIntervalSecs int, logger *slog.Logger) (*PoolRegistrar, error) {
	return newPoolRegistrar(clients, lbNames, kindAppGateway, time.Duration(refreshIntervalSecs)*time.Second, logger)
}

func newPoolRegistrar(clients *Clients, lbNames []string, kind targetKind, refreshInterval time.Duration, logger *slog.Logger) (*PoolRegistrar, error) {
	if clients == nil {
		return nil, errors.New("Azure clients must not be nil")
	}
	if len(lbNames) == 0 {
		return nil, fmt.Errorf("'lb_names' required for Azure registrar")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &PoolRegistrar{
		clients:         clients,
		lbNames:         lbNames,
		kind:            kind,
		refreshInterval: refreshInterval,
		logger:          logger,
		nowFn:           time.Now,
		refreshSem:      make(chan struct{}, 1),
		lastResult:      true,
	}, nil
}

type poolTarget struct {
	name    string
	poolIDs []string
}

func (r *PoolRegistrar) listTargets(ctx context.Context) ([]poolTarget, error) {
	var out []poolTarget
	if r.kind == kindLoadBalancer {
		lbs, err := r.clients.Network.ListAllLoadBalancers(ctx)
		if err != nil {
			return nil, err
		}
		for _, lb := range lbs {
			if lb.Name == nil || !slices.Contains(r.lbNames, *lb.Name) {
				continue
			}
			var ids []string
			if lb.Properties != nil {
				for _, bp := range lb.Properties.BackendAddressPools {
					if bp != nil && bp.ID != nil {
						ids = append(ids, *bp.ID)
					}
				}
			}
			out = append(out, poolTarget{name: *lb.Name, poolIDs: ids})
		}
		return out, nil
	}

	gws, err := r.clients.Network.ListAllAppGateways(ctx)
	if err != nil {
		return nil, err
	}
	for _, gw := range gws {
		if gw.Name == nil || !slices.Contains(r.lbNames, *gw.Name) {
			continue
		}
		var ids []string
		if gw.Properties != nil {
			for _, bp := range gw.Properties.BackendAddressPools {
				if bp != nil && bp.ID != nil {
					ids = append(ids, *bp.ID)
				}
			}
		}
		out = append(out, poolTarget{name: *gw.Name, poolIDs: ids})
	}
	return out, nil
}

func (r *PoolRegistrar) currentVMAndNICs(ctx context.Context) (string, *armcompute.VirtualMachine, []*armnetwork.Interface, error) {
	vmID, err := r.clients.IMDS.GetMetadata(ctx, "compute/vmId")
	if err != nil {
		return "", nil, nil, fmt.Errorf("failed to get Azure vmId from IMDS: %w", err)
	}
	if vmID == "" {
		return "", nil, nil, errors.New("empty Azure vmId returned from IMDS")
	}
	vms, err := r.clients.Compute.ListAllVMs(ctx)
	if err != nil {
		return vmID, nil, nil, err
	}
	var matchedVM *armcompute.VirtualMachine
	for _, vm := range vms {
		if vm != nil && vm.Properties != nil && vm.Properties.VMID != nil && strings.EqualFold(*vm.Properties.VMID, vmID) {
			matchedVM = vm
			break
		}
	}
	if matchedVM == nil {
		return vmID, nil, nil, fmt.Errorf("VM with vmId %q not found in subscription", vmID)
	}

	allNICs, err := r.clients.Network.ListAllNICs(ctx)
	if err != nil {
		return vmID, matchedVM, nil, err
	}
	nicByID := make(map[string]*armnetwork.Interface, len(allNICs))
	for _, nic := range allNICs {
		if nic != nil && nic.ID != nil {
			nicByID[strings.ToLower(*nic.ID)] = nic
		}
	}

	var vmNICs []*armnetwork.Interface
	if matchedVM.Properties.NetworkProfile != nil {
		for _, ref := range matchedVM.Properties.NetworkProfile.NetworkInterfaces {
			if ref != nil && ref.ID != nil {
				if nic, ok := nicByID[strings.ToLower(*ref.ID)]; ok {
					vmNICs = append(vmNICs, nic)
				}
			}
		}
	}
	return vmID, matchedVM, vmNICs, nil
}

func containsARMID(ids []string, needle string) bool {
	for _, id := range ids {
		if strings.EqualFold(id, needle) {
			return true
		}
	}
	return false
}

func (r *PoolRegistrar) findMatchedPool(target poolTarget, nics []*armnetwork.Interface) (*armnetwork.Interface, *armnetwork.InterfaceIPConfiguration, string) {
	for _, nic := range nics {
		if nic.Properties == nil {
			continue
		}
		for _, ipCfg := range nic.Properties.IPConfigurations {
			if ipCfg == nil || ipCfg.Properties == nil {
				continue
			}
			if r.kind == kindLoadBalancer {
				for _, bp := range ipCfg.Properties.LoadBalancerBackendAddressPools {
					if bp != nil && bp.ID != nil && containsARMID(target.poolIDs, *bp.ID) {
						return nic, ipCfg, *bp.ID
					}
				}
			} else {
				for _, bp := range ipCfg.Properties.ApplicationGatewayBackendAddressPools {
					if bp != nil && bp.ID != nil && containsARMID(target.poolIDs, *bp.ID) {
						return nic, ipCfg, *bp.ID
					}
				}
			}
		}
	}
	return nil, nil, ""
}

func findPrimaryNICAndIPConfig(nics []*armnetwork.Interface) (*armnetwork.Interface, *armnetwork.InterfaceIPConfiguration) {
	for _, nic := range nics {
		if nic.Properties == nil || nic.Properties.Primary == nil || !*nic.Properties.Primary {
			continue
		}
		if len(nic.Properties.IPConfigurations) > 0 && nic.Properties.IPConfigurations[0] != nil {
			return nic, nic.Properties.IPConfigurations[0]
		}
	}
	// Single-NIC VMs may omit Primary (nil); fall back safely.
	if len(nics) == 1 && nics[0] != nil && nics[0].Properties != nil &&
		len(nics[0].Properties.IPConfigurations) > 0 && nics[0].Properties.IPConfigurations[0] != nil {
		return nics[0], nics[0].Properties.IPConfigurations[0]
	}
	return nil, nil
}

func (r *PoolRegistrar) saveNIC(ctx context.Context, nic *armnetwork.Interface) (*armnetwork.Interface, error) {
	if nic == nil || nic.ID == nil || nic.Name == nil {
		return nil, errors.New("invalid Azure NIC object")
	}
	rg, err := extractResourceGroup(*nic.ID)
	if err != nil {
		return nil, err
	}
	return r.clients.Network.SaveNIC(ctx, rg, *nic.Name, *nic)
}

// Add registers the current Azure VM's primary NIC with all configured Load Balancers or App Gateways,
// batching all pool additions onto the primary NIC into a single ARM SaveNIC LRO.
func (r *PoolRegistrar) Add(ctx context.Context) error {
	vmID, _, nics, err := r.currentVMAndNICs(ctx)
	if err != nil {
		return err
	}
	targets, err := r.listTargets(ctx)
	if err != nil {
		return err
	}
	if len(targets) < len(r.lbNames) {
		r.logger.Warn("some configured Azure load balancers/gateways were not found", "requested", r.lbNames, "found", len(targets))
	}

	var primaryNIC *armnetwork.Interface
	var primaryIPCfg *armnetwork.InterfaceIPConfiguration
	mutated := false

	for _, target := range targets {
		if nic, _, _ := r.findMatchedPool(target, nics); nic != nil {
			r.logger.Info("VM already registered with Azure target", "resource", target.name, "instance", vmID, "action", "none")
			continue
		}
		if len(target.poolIDs) == 0 {
			return fmt.Errorf("azure target %q has no backend address pools", target.name)
		}
		if primaryNIC == nil {
			primaryNIC, primaryIPCfg = findPrimaryNICAndIPConfig(nics)
			if primaryNIC == nil || primaryIPCfg == nil || primaryIPCfg.Properties == nil {
				return fmt.Errorf("failed to find primary NIC IP configuration for VM %s", vmID)
			}
		}
		poolID := target.poolIDs[0]
		if r.kind == kindLoadBalancer {
			primaryIPCfg.Properties.LoadBalancerBackendAddressPools = upsertLBPool(poolID, primaryIPCfg.Properties.LoadBalancerBackendAddressPools)
		} else {
			primaryIPCfg.Properties.ApplicationGatewayBackendAddressPools = upsertGWPool(poolID, primaryIPCfg.Properties.ApplicationGatewayBackendAddressPools)
		}
		mutated = true
		r.logger.Info("queuing VM registration with Azure target", "resource", target.name, "instance", vmID, "action", "register")
	}

	if mutated {
		if _, err := r.saveNIC(ctx, primaryNIC); err != nil {
			return fmt.Errorf("failed to register VM %s with Azure targets: %w", vmID, err)
		}
		r.mu.Lock()
		r.lastResult = true
		r.lastChecked = time.Time{} // Force next Check to verify against ARM.
		r.mu.Unlock()
	}
	return nil
}

// Remove deregisters the current Azure VM from all configured Load Balancers or App Gateways,
// batching pool removals per NIC and performing best-effort saves across all mutated NICs.
func (r *PoolRegistrar) Remove(ctx context.Context) error {
	vmID, _, nics, err := r.currentVMAndNICs(ctx)
	if err != nil {
		return err
	}
	targets, err := r.listTargets(ctx)
	if err != nil {
		return err
	}

	dirtyNICs := make(map[string]*armnetwork.Interface)
	for _, target := range targets {
		nic, ipCfg, matchedPoolID := r.findMatchedPool(target, nics)
		if nic == nil || ipCfg == nil || ipCfg.Properties == nil {
			r.logger.Info("VM not registered with Azure target", "resource", target.name, "instance", vmID, "action", "none")
			continue
		}
		if r.kind == kindLoadBalancer {
			ipCfg.Properties.LoadBalancerBackendAddressPools = dropLBPool(matchedPoolID, ipCfg.Properties.LoadBalancerBackendAddressPools)
		} else {
			ipCfg.Properties.ApplicationGatewayBackendAddressPools = dropGWPool(matchedPoolID, ipCfg.Properties.ApplicationGatewayBackendAddressPools)
		}
		dirtyNICs[strings.ToLower(*nic.ID)] = nic
		r.logger.Info("queuing VM deregistration from Azure target", "resource", target.name, "instance", vmID, "action", "remove")
	}

	var errs []error
	for _, nic := range dirtyNICs {
		if _, err := r.saveNIC(ctx, nic); err != nil {
			nicName := "<unnamed>"
			if nic != nil && nic.Name != nil {
				nicName = *nic.Name
			}
			errs = append(errs, fmt.Errorf("failed to deregister VM %s NIC %s: %w", vmID, nicName, err))
		}
	}
	return errors.Join(errs...)
}

// Check verifies registration status (for AzureGatewaySelfRegisterer with refresh_interval > 0).
// Uses a context-aware singleflight semaphore, negative caching (backoff TTL on failures),
// and a bounded detached refresh context so a cancelled client never poisons the cache.
func (r *PoolRegistrar) Check(ctx context.Context) (bool, string) {
	if r.kind != kindAppGateway || r.refreshInterval <= 0 {
		return true, "OK"
	}

	if ok, msg, hit := r.cachedCheck(); hit {
		return ok, msg
	}

	// Acquire singleflight token while respecting caller's context cancellation.
	select {
	case r.refreshSem <- struct{}{}:
		defer func() { <-r.refreshSem }()
	case <-ctx.Done():
		r.mu.Lock()
		res, ts := r.lastResult, r.lastChecked
		r.mu.Unlock()
		if ts.IsZero() {
			return false, "Azure registration check cancelled before initial check"
		}
		return res, fmt.Sprintf("Last check at epoch: %d", ts.Unix())
	}

	// Re-check cache after acquiring token.
	if ok, msg, hit := r.cachedCheck(); hit {
		return ok, msg
	}

	// Run ARM refresh with a bounded detached context so one aborted HTTP probe doesn't fail the check.
	armCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, _, nics, err := r.currentVMAndNICs(armCtx)
	if err != nil {
		r.logger.Error("azure health check failed to resolve VM", "error", err)
		completedAt := r.nowFn()
		r.recordCheck(false, completedAt)
		return false, "Azure registration check failed"
	}
	targets, err := r.listTargets(armCtx)
	if err != nil {
		r.logger.Error("azure health check failed to list gateways", "error", err)
		completedAt := r.nowFn()
		r.recordCheck(false, completedAt)
		return false, "Azure registration check failed"
	}

	anyHealthy := false
	for _, target := range targets {
		if nic, _, _ := r.findMatchedPool(target, nics); nic != nil {
			anyHealthy = true
			break
		}
	}
	completedAt := r.nowFn()
	r.recordCheck(anyHealthy, completedAt)
	return anyHealthy, fmt.Sprintf("Last check at epoch: %d", completedAt.Unix())
}

func (r *PoolRegistrar) cachedCheck() (bool, string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lastChecked.IsZero() {
		return false, "", false
	}
	ttl := r.refreshInterval
	if !r.lastResult {
		// Negative cache backoff (capped at 10s) prevents ARM 429 storms while still recovering quickly.
		if ttl > 10*time.Second {
			ttl = 10 * time.Second
		}
	}
	if r.nowFn().Sub(r.lastChecked) < ttl {
		return r.lastResult, fmt.Sprintf("Last check at epoch: %d", r.lastChecked.Unix()), true
	}
	return false, "", false
}

func (r *PoolRegistrar) recordCheck(healthy bool, at time.Time) {
	r.mu.Lock()
	r.lastResult = healthy
	r.lastChecked = at
	r.mu.Unlock()
}

func (r *PoolRegistrar) Synchronize(context.Context, bool) error {
	return errors.New("synchronize not supported on Azure registrar")
}

func upsertLBPool(poolID string, existing []*armnetwork.BackendAddressPool) []*armnetwork.BackendAddressPool {
	out := dropLBPool(poolID, existing)
	idCopy := poolID
	return append(out, &armnetwork.BackendAddressPool{ID: &idCopy})
}

func dropLBPool(poolID string, existing []*armnetwork.BackendAddressPool) []*armnetwork.BackendAddressPool {
	out := make([]*armnetwork.BackendAddressPool, 0, len(existing))
	for _, p := range existing {
		if p != nil && p.ID != nil && strings.EqualFold(*p.ID, poolID) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func upsertGWPool(poolID string, existing []*armnetwork.ApplicationGatewayBackendAddressPool) []*armnetwork.ApplicationGatewayBackendAddressPool {
	out := dropGWPool(poolID, existing)
	idCopy := poolID
	return append(out, &armnetwork.ApplicationGatewayBackendAddressPool{ID: &idCopy})
}

func dropGWPool(poolID string, existing []*armnetwork.ApplicationGatewayBackendAddressPool) []*armnetwork.ApplicationGatewayBackendAddressPool {
	out := make([]*armnetwork.ApplicationGatewayBackendAddressPool, 0, len(existing))
	for _, p := range existing {
		if p != nil && p.ID != nil && strings.EqualFold(*p.ID, poolID) {
			continue
		}
		out = append(out, p)
	}
	return out
}
