package aws

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	elbv2types "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2/types"
)

// ELBv2SelfRegistrar registers/deregisters the current EC2 instance with an ALB/NLB target group.
type ELBv2SelfRegistrar struct {
	clients        *Clients
	targetGroupARN string
	logger         *slog.Logger
}

// NewELBv2SelfRegistrar creates an ELBv2SelfRegistrar.
func NewELBv2SelfRegistrar(clients *Clients, targetGroupARN string, logger *slog.Logger) (*ELBv2SelfRegistrar, error) {
	if clients == nil {
		return nil, errors.New("AWS clients must not be nil")
	}
	if targetGroupARN == "" {
		return nil, fmt.Errorf("'target_group_arn' required for elbv2.ElbSelfRegisterer")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ELBv2SelfRegistrar{
		clients:        clients,
		targetGroupARN: targetGroupARN,
		logger:         logger,
	}, nil
}

func (r *ELBv2SelfRegistrar) Add(ctx context.Context) error {
	instanceID, err := r.clients.currentInstanceID(ctx)
	if err != nil {
		return err
	}
	if _, err := r.clients.ELBv2.RegisterTargets(ctx, &elasticloadbalancingv2.RegisterTargetsInput{
		TargetGroupArn: awssdk.String(r.targetGroupARN),
		Targets:        []elbv2types.TargetDescription{{Id: awssdk.String(instanceID)}},
	}); err != nil {
		return err
	}
	r.logger.Info("registered target with ELBv2", "resource", r.targetGroupARN, "instance", instanceID, "action", "register")
	return nil
}

func (r *ELBv2SelfRegistrar) Remove(ctx context.Context) error {
	instanceID, err := r.clients.currentInstanceID(ctx)
	if err != nil {
		return err
	}
	if _, err := r.clients.ELBv2.DeregisterTargets(ctx, &elasticloadbalancingv2.DeregisterTargetsInput{
		TargetGroupArn: awssdk.String(r.targetGroupARN),
		Targets:        []elbv2types.TargetDescription{{Id: awssdk.String(instanceID)}},
	}); err != nil {
		return err
	}
	r.logger.Info("deregistered target from ELBv2", "resource", r.targetGroupARN, "instance", instanceID, "action", "remove")
	return nil
}

func (r *ELBv2SelfRegistrar) Check(context.Context) (bool, string) { return true, "OK" }
func (r *ELBv2SelfRegistrar) Synchronize(context.Context, bool) error {
	return errors.New("synchronize not supported on elbv2.ElbSelfRegisterer")
}
