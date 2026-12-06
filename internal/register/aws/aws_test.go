package aws

import (
	"context"
	"testing"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancing"
	elbtypes "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancing/types"
	"github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	r53types "github.com/aws/aws-sdk-go-v2/service/route53/types"
	"github.com/thinker0/aurproxy-go/internal/source"
)

type fakeIMDS struct{ vals map[string]string }

func (f fakeIMDS) GetMetadata(_ context.Context, path string) (string, error) {
	return f.vals[path], nil
}

type fakeEC2 struct{ hostToID map[string]string }

func (f fakeEC2) DescribeInstances(_ context.Context, in *ec2.DescribeInstancesInput, _ ...func(*ec2.Options)) (*ec2.DescribeInstancesOutput, error) {
	host := in.Filters[0].Values[0]
	id := f.hostToID[host]
	if id == "" {
		return &ec2.DescribeInstancesOutput{}, nil
	}
	return &ec2.DescribeInstancesOutput{
		Reservations: []ec2types.Reservation{{
			Instances: []ec2types.Instance{{InstanceId: awssdk.String(id)}},
		}},
	}, nil
}

type fakeELB struct {
	instances   map[string][]string
	registered  []string
	deregistered []string
}

func (f *fakeELB) DescribeLoadBalancers(_ context.Context, in *elasticloadbalancing.DescribeLoadBalancersInput, _ ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.DescribeLoadBalancersOutput, error) {
	name := in.LoadBalancerNames[0]
	var insts []elbtypes.Instance
	for _, id := range f.instances[name] {
		insts = append(insts, elbtypes.Instance{InstanceId: awssdk.String(id)})
	}
	return &elasticloadbalancing.DescribeLoadBalancersOutput{
		LoadBalancerDescriptions: []elbtypes.LoadBalancerDescription{{Instances: insts}},
	}, nil
}

func (f *fakeELB) RegisterInstancesWithLoadBalancer(_ context.Context, in *elasticloadbalancing.RegisterInstancesWithLoadBalancerInput, _ ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.RegisterInstancesWithLoadBalancerOutput, error) {
	for _, i := range in.Instances {
		f.registered = append(f.registered, *i.InstanceId)
	}
	return &elasticloadbalancing.RegisterInstancesWithLoadBalancerOutput{}, nil
}

func (f *fakeELB) DeregisterInstancesFromLoadBalancer(_ context.Context, in *elasticloadbalancing.DeregisterInstancesFromLoadBalancerInput, _ ...func(*elasticloadbalancing.Options)) (*elasticloadbalancing.DeregisterInstancesFromLoadBalancerOutput, error) {
	for _, i := range in.Instances {
		f.deregistered = append(f.deregistered, *i.InstanceId)
	}
	return &elasticloadbalancing.DeregisterInstancesFromLoadBalancerOutput{}, nil
}

type fakeELBv2 struct {
	registered   []string
	deregistered []string
}

func (f *fakeELBv2) RegisterTargets(_ context.Context, in *elasticloadbalancingv2.RegisterTargetsInput, _ ...func(*elasticloadbalancingv2.Options)) (*elasticloadbalancingv2.RegisterTargetsOutput, error) {
	for _, t := range in.Targets {
		f.registered = append(f.registered, *t.Id)
	}
	return &elasticloadbalancingv2.RegisterTargetsOutput{}, nil
}

func (f *fakeELBv2) DeregisterTargets(_ context.Context, in *elasticloadbalancingv2.DeregisterTargetsInput, _ ...func(*elasticloadbalancingv2.Options)) (*elasticloadbalancingv2.DeregisterTargetsOutput, error) {
	for _, t := range in.Targets {
		f.deregistered = append(f.deregistered, *t.Id)
	}
	return &elasticloadbalancingv2.DeregisterTargetsOutput{}, nil
}

type fakeRoute53 struct {
	pages   [][]r53types.ResourceRecordSet
	changes []r53types.Change
}

func (f *fakeRoute53) ListResourceRecordSets(_ context.Context, in *route53.ListResourceRecordSetsInput, _ ...func(*route53.Options)) (*route53.ListResourceRecordSetsOutput, error) {
	pageIdx := 0
	if in.StartRecordIdentifier != nil && *in.StartRecordIdentifier == "page2" {
		pageIdx = 1
	}
	out := &route53.ListResourceRecordSetsOutput{
		ResourceRecordSets: f.pages[pageIdx],
	}
	if pageIdx == 0 && len(f.pages) > 1 {
		out.IsTruncated = true
		out.NextRecordName = in.StartRecordName
		out.NextRecordType = r53types.RRTypeCname
		out.NextRecordIdentifier = awssdk.String("page2")
	}
	return out, nil
}

func (f *fakeRoute53) ChangeResourceRecordSets(_ context.Context, in *route53.ChangeResourceRecordSetsInput, _ ...func(*route53.Options)) (*route53.ChangeResourceRecordSetsOutput, error) {
	f.changes = append(f.changes, in.ChangeBatch.Changes...)
	return &route53.ChangeResourceRecordSetsOutput{}, nil
}

func TestELBSelfAndJobRegistrars(t *testing.T) {
	elbMock := &fakeELB{instances: map[string][]string{"lb-1": {"i-old"}}}
	clients := &Clients{
		IMDS: fakeIMDS{vals: map[string]string{"instance-id": "i-self"}},
		EC2:  fakeEC2{hostToID: map[string]string{"host-a": "i-a"}},
		ELB:  elbMock,
	}

	selfReg, err := NewELBSelfRegistrar(clients, []string{"lb-1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := selfReg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(elbMock.registered) != 1 || elbMock.registered[0] != "i-self" {
		t.Fatalf("expected i-self registered, got %v", elbMock.registered)
	}

	src, _ := source.NewStaticSource(map[string]any{"name": "s", "host": "host-a", "port": 8080}, nil, nil, nil)
	jobReg, err := NewELBJobRegistrar(clients, []string{"lb-1"}, src, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Dry-run write=false should not call register/deregister.
	if err := jobReg.Synchronize(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if len(elbMock.registered) != 1 || len(elbMock.deregistered) != 0 {
		t.Fatalf("dry-run mutated ELB state")
	}
	// Real write=true should register i-a and deregister i-old.
	if err := jobReg.Synchronize(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if len(elbMock.registered) != 2 || elbMock.registered[1] != "i-a" {
		t.Fatalf("expected i-a registered, got %v", elbMock.registered)
	}
	if len(elbMock.deregistered) != 1 || elbMock.deregistered[0] != "i-old" {
		t.Fatalf("expected i-old deregistered, got %v", elbMock.deregistered)
	}
}

func TestELBv2AndRoute53Pagination(t *testing.T) {
	v2Mock := &fakeELBv2{}
	r53Mock := &fakeRoute53{
		pages: [][]r53types.ResourceRecordSet{
			{{Name: awssdk.String("app.example.com."), Type: r53types.RRTypeCname, SetIdentifier: awssdk.String("h1.ec2"), TTL: awssdk.Int64(60)}},
			{{Name: awssdk.String("app.example.com."), Type: r53types.RRTypeCname, SetIdentifier: awssdk.String("h2.ec2"), TTL: awssdk.Int64(60)}},
		},
	}
	clients := &Clients{
		IMDS:    fakeIMDS{vals: map[string]string{"instance-id": "i-v2", "public-hostname": "h3.ec2"}},
		ELBv2:   v2Mock,
		Route53: r53Mock,
	}

	v2Reg, err := NewELBv2SelfRegistrar(clients, "arn:aws:elasticloadbalancing:us-east-1:123:targetgroup/tg/abc", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := v2Reg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := v2Reg.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(v2Mock.registered) != 1 || len(v2Mock.deregistered) != 1 {
		t.Fatalf("unexpected elbv2 ops: reg=%v dereg=%v", v2Mock.registered, v2Mock.deregistered)
	}

	r53Reg, err := NewRoute53SelfRegistrar(clients, "app.example.com", "Z123", 30, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r53Reg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(r53Mock.changes) != 1 || r53Mock.changes[0].Action != r53types.ChangeActionCreate {
		t.Fatalf("expected CREATE change, got %+v", r53Mock.changes)
	}
	// Existing record TTL (60) must be preserved when creating a peer weighted record.
	if *r53Mock.changes[0].ResourceRecordSet.TTL != 60 {
		t.Fatalf("expected inherited TTL 60, got %d", *r53Mock.changes[0].ResourceRecordSet.TTL)
	}
}
