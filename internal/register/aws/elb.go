package aws

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancing"
	elbtypes "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancing/types"
	"github.com/thinker0/aurproxy-go/internal/source"
)

type elbBase struct {
	clients  *Clients
	elbNames []string
	logger   *slog.Logger
}

func (b *elbBase) getELBInstanceIDs(ctx context.Context, elbName string) ([]string, error) {
	out, err := b.clients.ELB.DescribeLoadBalancers(ctx, &elasticloadbalancing.DescribeLoadBalancersInput{
		LoadBalancerNames: []string{elbName},
	})
	if err != nil {
		return nil, err
	}
	if len(out.LoadBalancerDescriptions) == 0 {
		return nil, fmt.Errorf("ELB %q not found", elbName)
	}
	var ids []string
	for _, inst := range out.LoadBalancerDescriptions[0].Instances {
		if inst.InstanceId != nil {
			ids = append(ids, *inst.InstanceId)
		}
	}
	return ids, nil
}

// ELBSelfRegistrar registers/deregisters the current EC2 instance with Classic ELBs.
type ELBSelfRegistrar struct {
	elbBase
}

// NewELBSelfRegistrar creates an ELBSelfRegistrar.
func NewELBSelfRegistrar(clients *Clients, elbNames []string, logger *slog.Logger) (*ELBSelfRegistrar, error) {
	if clients == nil {
		return nil, errors.New("AWS clients must not be nil")
	}
	if len(elbNames) == 0 {
		return nil, fmt.Errorf("'elb_names' required for ElbSelfRegisterer")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ELBSelfRegistrar{elbBase{clients: clients, elbNames: elbNames, logger: logger}}, nil
}

func (r *ELBSelfRegistrar) Add(ctx context.Context) error {
	instanceID, err := r.clients.currentInstanceID(ctx)
	if err != nil {
		return err
	}
	for _, name := range r.elbNames {
		ids, err := r.getELBInstanceIDs(ctx, name)
		if err != nil {
			return err
		}
		if !slices.Contains(ids, instanceID) {
			r.logger.Info("registering instance with ELB", "resource", name, "instance", instanceID, "action", "register")
			if _, err := r.clients.ELB.RegisterInstancesWithLoadBalancer(ctx, &elasticloadbalancing.RegisterInstancesWithLoadBalancerInput{
				LoadBalancerName: awssdk.String(name),
				Instances:        []elbtypes.Instance{{InstanceId: awssdk.String(instanceID)}},
			}); err != nil {
				return err
			}
		} else {
			r.logger.Info("instance already registered with ELB", "resource", name, "instance", instanceID, "action", "none")
		}
	}
	return nil
}

func (r *ELBSelfRegistrar) Remove(ctx context.Context) error {
	instanceID, err := r.clients.currentInstanceID(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, name := range r.elbNames {
		ids, err := r.getELBInstanceIDs(ctx, name)
		if err != nil {
			errs = append(errs, fmt.Errorf("ELB %s describe failed: %w", name, err))
			continue
		}
		if slices.Contains(ids, instanceID) {
			r.logger.Info("removing instance from ELB", "resource", name, "instance", instanceID, "action", "remove")
			if _, err := r.clients.ELB.DeregisterInstancesFromLoadBalancer(ctx, &elasticloadbalancing.DeregisterInstancesFromLoadBalancerInput{
				LoadBalancerName: awssdk.String(name),
				Instances:        []elbtypes.Instance{{InstanceId: awssdk.String(instanceID)}},
			}); err != nil {
				errs = append(errs, fmt.Errorf("ELB %s deregister failed: %w", name, err))
			}
		} else {
			r.logger.Info("instance not registered with ELB", "resource", name, "instance", instanceID, "action", "none")
		}
	}
	return errors.Join(errs...)
}

func (r *ELBSelfRegistrar) Check(context.Context) (bool, string) { return true, "OK" }
func (r *ELBSelfRegistrar) Synchronize(context.Context, bool) error {
	return errors.New("synchronize not supported on ElbSelfRegisterer")
}

// ELBJobRegistrar synchronizes Classic ELB membership with a discovered ProxySource.
type ELBJobRegistrar struct {
	elbBase
	src                  source.Source
	removeOtherInstances bool
}

// NewELBJobRegistrar creates an ELBJobRegistrar.
func NewELBJobRegistrar(clients *Clients, elbNames []string, src source.Source, removeOther bool, logger *slog.Logger) (*ELBJobRegistrar, error) {
	if clients == nil {
		return nil, errors.New("AWS clients must not be nil")
	}
	if src == nil {
		return nil, errors.New("source must not be nil for ElbJobRegisterer")
	}
	if len(elbNames) == 0 {
		return nil, fmt.Errorf("'elb_names' required for ElbJobRegisterer")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ELBJobRegistrar{
		elbBase:              elbBase{clients: clients, elbNames: elbNames, logger: logger},
		src:                  src,
		removeOtherInstances: removeOther,
	}, nil
}

func (r *ELBJobRegistrar) Add(context.Context) error            { return errors.New("add not supported on ElbJobRegisterer") }
func (r *ELBJobRegistrar) Remove(context.Context) error         { return errors.New("remove not supported on ElbJobRegisterer") }
func (r *ELBJobRegistrar) Check(context.Context) (bool, string) { return true, "OK" }

func (r *ELBJobRegistrar) Synchronize(ctx context.Context, write bool) error {
	if err := r.src.Start(ctx); err != nil {
		return err
	}
	defer r.src.Stop()

	desiredSet := make(map[string]struct{})
	for _, ep := range r.src.Endpoints() {
		id, err := r.clients.instanceIDForHostname(ctx, ep.Host)
		if err != nil {
			return err
		}
		if id != "" {
			desiredSet[id] = struct{}{}
		}
	}

	for _, name := range r.elbNames {
		currentIDs, err := r.getELBInstanceIDs(ctx, name)
		if err != nil {
			return err
		}
		currentSet := make(map[string]struct{}, len(currentIDs))
		for _, id := range currentIDs {
			currentSet[id] = struct{}{}
		}

		for id := range desiredSet {
			if _, ok := currentSet[id]; !ok {
				r.logger.Info("synchronize register ELB instance", "resource", name, "instance", id, "write", write)
				if write {
					if _, err := r.clients.ELB.RegisterInstancesWithLoadBalancer(ctx, &elasticloadbalancing.RegisterInstancesWithLoadBalancerInput{
						LoadBalancerName: awssdk.String(name),
						Instances:        []elbtypes.Instance{{InstanceId: awssdk.String(id)}},
					}); err != nil {
						return err
					}
				}
			}
		}

		if r.removeOtherInstances {
			if len(desiredSet) == 0 && len(currentSet) > 0 {
				return fmt.Errorf("refusing to remove all %d instances from ELB %s when discovered instance set is empty", len(currentSet), name)
			}
			for id := range currentSet {
				if _, ok := desiredSet[id]; !ok {
					r.logger.Info("synchronize remove ELB instance", "resource", name, "instance", id, "write", write)
					if write {
						if _, err := r.clients.ELB.DeregisterInstancesFromLoadBalancer(ctx, &elasticloadbalancing.DeregisterInstancesFromLoadBalancerInput{
							LoadBalancerName: awssdk.String(name),
							Instances:        []elbtypes.Instance{{InstanceId: awssdk.String(id)}},
						}); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}
