//go:build !noaws

package register

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/thinker0/aurproxy-go/internal/config"
	awsreg "github.com/thinker0/aurproxy-go/internal/register/aws"
	"github.com/thinker0/aurproxy-go/internal/source"
)

func init() {
	RegisterProvider([]string{
		"tellapart.aurproxy.register.elb.ElbSelfRegisterer",
		"aws_elb_self",
	}, func(ctx context.Context, args map[string]string, _ source.Source, logger *slog.Logger) (Registrar, error) {
		clients, err := awsreg.NewClients(ctx, args["region"], args["access_key"], args["secret_key"])
		if err != nil {
			return nil, err
		}
		return awsreg.NewELBSelfRegistrar(clients, splitCSV(args["elb_names"]), logger)
	})

	RegisterProvider([]string{
		"tellapart.aurproxy.register.elb.ElbJobRegisterer",
		"aws_elb_job",
	}, func(ctx context.Context, args map[string]string, src source.Source, logger *slog.Logger) (Registrar, error) {
		if src == nil {
			return nil, fmt.Errorf("source required for ElbJobRegisterer")
		}
		clients, err := awsreg.NewClients(ctx, args["region"], args["access_key"], args["secret_key"])
		if err != nil {
			return nil, err
		}
		return awsreg.NewELBJobRegistrar(
			clients,
			splitCSV(args["elb_names"]),
			src,
			config.IsTruish(args["remove_other_instances"]),
			logger,
		)
	})

	RegisterProvider([]string{
		"tellapart.aurproxy.register.elbv2.ElbSelfRegisterer",
		"aws_elbv2_self",
	}, func(ctx context.Context, args map[string]string, _ source.Source, logger *slog.Logger) (Registrar, error) {
		clients, err := awsreg.NewClients(ctx, args["region"], args["access_key"], args["secret_key"])
		if err != nil {
			return nil, err
		}
		return awsreg.NewELBv2SelfRegistrar(clients, args["target_group_arn"], logger)
	})

	RegisterProvider([]string{
		"tellapart.aurproxy.register.route53.Route53SelfRegisterer",
		"aws_route53_self",
	}, func(ctx context.Context, args map[string]string, _ source.Source, logger *slog.Logger) (Registrar, error) {
		clients, err := awsreg.NewClients(ctx, args["region"], args["access_key"], args["secret_key"])
		if err != nil {
			return nil, err
		}
		ttl, err := config.ToInt(args["ttl"])
		if err != nil {
			return nil, fmt.Errorf("invalid ttl %q: %w", args["ttl"], err)
		}
		return awsreg.NewRoute53SelfRegistrar(clients, args["domain"], args["hosted_zone_id"], int64(ttl), logger)
	})

	RegisterProvider([]string{
		"tellapart.aurproxy.register.route53.Route53JobRegisterer",
		"aws_route53_job",
	}, func(ctx context.Context, args map[string]string, src source.Source, logger *slog.Logger) (Registrar, error) {
		if src == nil {
			return nil, fmt.Errorf("source required for Route53JobRegisterer")
		}
		clients, err := awsreg.NewClients(ctx, args["region"], args["access_key"], args["secret_key"])
		if err != nil {
			return nil, err
		}
		ttl, err := config.ToInt(args["ttl"])
		if err != nil {
			return nil, fmt.Errorf("invalid ttl %q: %w", args["ttl"], err)
		}
		return awsreg.NewRoute53JobRegistrar(
			clients,
			args["domain"],
			args["hosted_zone_id"],
			int64(ttl),
			src,
			config.IsTruish(args["remove_other_instances"]),
			logger,
		)
	})
}
