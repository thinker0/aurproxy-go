package aws

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancing"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	"github.com/aws/aws-sdk-go-v2/service/route53"
)

// MetadataAPI fetches EC2 instance metadata (IMDSv2 with automatic IMDSv1 fallback).
type MetadataAPI interface {
	GetMetadata(ctx context.Context, path string) (string, error)
}

// EC2API is the minimal EC2 interface needed for hostname->instance-id resolution.
type EC2API interface {
	DescribeInstances(ctx context.Context, params *ec2.DescribeInstancesInput, optFns ...func(*ec2.Options)) (*ec2.DescribeInstancesOutput, error)
}

// ELBAPI is the minimal Classic ELB interface.
type ELBAPI interface {
	DescribeLoadBalancers(ctx context.Context, params *elasticloadbalancing.DescribeLoadBalancersInput, optFns ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.DescribeLoadBalancersOutput, error)
	RegisterInstancesWithLoadBalancer(ctx context.Context, params *elasticloadbalancing.RegisterInstancesWithLoadBalancerInput, optFns ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.RegisterInstancesWithLoadBalancerOutput, error)
	DeregisterInstancesFromLoadBalancer(ctx context.Context, params *elasticloadbalancing.DeregisterInstancesFromLoadBalancerInput, optFns ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.DeregisterInstancesFromLoadBalancerOutput, error)
}

// ELBv2API is the minimal ALB/NLB Target Group interface.
type ELBv2API interface {
	RegisterTargets(ctx context.Context, params *elasticloadbalancingv2.RegisterTargetsInput, optFns ...func(*elasticloadbalancingv2.Options)) (*elasticloadbalancingv2.RegisterTargetsOutput, error)
	DeregisterTargets(ctx context.Context, params *elasticloadbalancingv2.DeregisterTargetsInput, optFns ...func(*elasticloadbalancingv2.Options)) (*elasticloadbalancingv2.DeregisterTargetsOutput, error)
}

// Route53API is the minimal Route53 interface.
type Route53API interface {
	ListResourceRecordSets(ctx context.Context, params *route53.ListResourceRecordSetsInput, optFns ...func(*route53.Options)) (*route53.ListResourceRecordSetsOutput, error)
	ChangeResourceRecordSets(ctx context.Context, params *route53.ChangeResourceRecordSetsInput, optFns ...func(*route53.Options)) (*route53.ChangeResourceRecordSetsOutput, error)
}

// Clients bundles all AWS service clients used by registrars.
type Clients struct {
	IMDS    MetadataAPI
	EC2     EC2API
	ELB     ELBAPI
	ELBv2   ELBv2API
	Route53 Route53API
}

type realIMDS struct {
	client *imds.Client
}

const maxIMDSBodyBytes = 64 << 10 // 64 KiB cap

func (r realIMDS) GetMetadata(ctx context.Context, path string) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := r.client.GetMetadata(reqCtx, &imds.GetMetadataInput{Path: path})
	if err != nil {
		return "", err
	}
	defer func() { _ = out.Content.Close() }()
	b, err := io.ReadAll(io.LimitReader(out.Content, maxIMDSBodyBytes))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// NewClients initializes AWS SDK v2 clients using static credentials if provided,
// otherwise falling back to the default AWS credential chain.
func NewClients(ctx context.Context, region, accessKey, secretKey string) (*Clients, error) {
	if region == "" {
		return nil, fmt.Errorf("'region' required for AWS registrar")
	}
	if (accessKey == "") != (secretKey == "") {
		return nil, fmt.Errorf("both 'access_key' and 'secret_key' must be provided together")
	}
	var opts []func(*awsconfig.LoadOptions) error
	opts = append(opts, awsconfig.WithRegion(region))
	if accessKey != "" && secretKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}
	return &Clients{
		IMDS:    realIMDS{client: imds.NewFromConfig(cfg)},
		EC2:     ec2.NewFromConfig(cfg),
		ELB:     elasticloadbalancing.NewFromConfig(cfg),
		ELBv2:   elasticloadbalancingv2.NewFromConfig(cfg),
		Route53: route53.NewFromConfig(cfg),
	}, nil
}

func (c *Clients) currentInstanceID(ctx context.Context) (string, error) {
	id, err := c.IMDS.GetMetadata(ctx, "instance-id")
	if err != nil {
		return "", fmt.Errorf("failed to get EC2 instance-id from IMDS: %w", err)
	}
	if id == "" {
		return "", fmt.Errorf("empty EC2 instance-id returned from IMDS")
	}
	return id, nil
}

func (c *Clients) currentPublicHostname(ctx context.Context) (string, error) {
	host, err := c.IMDS.GetMetadata(ctx, "public-hostname")
	if err != nil {
		return "", fmt.Errorf("failed to get EC2 public-hostname from IMDS: %w", err)
	}
	if host == "" {
		return "", fmt.Errorf("empty EC2 public-hostname returned from IMDS")
	}
	return host, nil
}

func (c *Clients) instanceIDForHostname(ctx context.Context, hostname string) (string, error) {
	var nextToken *string
	for {
		out, err := c.EC2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
			Filters: []ec2types.Filter{
				{Name: awssdk.String("dns-name"), Values: []string{hostname}},
				{Name: awssdk.String("instance-state-name"), Values: []string{"running"}},
			},
			NextToken: nextToken,
		})
		if err != nil {
			return "", err
		}
		for _, res := range out.Reservations {
			for _, inst := range res.Instances {
				if inst.InstanceId != nil && *inst.InstanceId != "" {
					return *inst.InstanceId, nil
				}
			}
		}
		if out.NextToken == nil || *out.NextToken == "" {
			break
		}
		nextToken = out.NextToken
	}
	return "", nil
}
