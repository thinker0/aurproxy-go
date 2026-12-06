package aws

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/route53"
	r53types "github.com/aws/aws-sdk-go-v2/service/route53/types"
	"github.com/thinker0/aurproxy-go/internal/source"
)

type route53Base struct {
	clients      *Clients
	domain       string
	hostedZoneID string
	ttl          int64
	logger       *slog.Logger
}

func newRoute53Base(clients *Clients, domain, hostedZoneID string, ttl int64, logger *slog.Logger) (route53Base, error) {
	if clients == nil {
		return route53Base{}, errors.New("AWS clients must not be nil")
	}
	if domain == "" {
		return route53Base{}, fmt.Errorf("'domain' required for Route53 registrar")
	}
	if hostedZoneID == "" {
		return route53Base{}, fmt.Errorf("'hosted_zone_id' required for Route53 registrar")
	}
	if ttl <= 0 {
		return route53Base{}, fmt.Errorf("'ttl' must be > 0 for Route53 registrar (got %d)", ttl)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return route53Base{
		clients:      clients,
		domain:       strings.ToLower(strings.TrimRight(domain, ".")) + ".",
		hostedZoneID: hostedZoneID,
		ttl:          ttl,
		logger:       logger,
	}, nil
}

func (b *route53Base) getRecords(ctx context.Context) ([]r53types.ResourceRecordSet, error) {
	var records []r53types.ResourceRecordSet
	startName := awssdk.String(b.domain)
	startType := r53types.RRTypeCname
	var startIdentifier *string

	for {
		out, err := b.clients.Route53.ListResourceRecordSets(ctx, &route53.ListResourceRecordSetsInput{
			HostedZoneId:          awssdk.String(b.hostedZoneID),
			StartRecordName:       startName,
			StartRecordType:       startType,
			StartRecordIdentifier: startIdentifier,
		})
		if err != nil {
			return nil, err
		}
		for _, rrs := range out.ResourceRecordSets {
			if rrs.Name != nil && *rrs.Name == b.domain && rrs.Type == r53types.RRTypeCname {
				records = append(records, rrs)
			}
		}
		if !out.IsTruncated || out.NextRecordName == nil {
			break
		}
		// Stop early once pagination moves past our target domain.
		if *out.NextRecordName != b.domain {
			break
		}
		startName = out.NextRecordName
		startType = out.NextRecordType
		startIdentifier = out.NextRecordIdentifier
	}
	return records, nil
}

func (b *route53Base) changeRecord(ctx context.Context, action r53types.ChangeAction, hostname string, ttl int64) error {
	_, err := b.clients.Route53.ChangeResourceRecordSets(ctx, &route53.ChangeResourceRecordSetsInput{
		HostedZoneId: awssdk.String(b.hostedZoneID),
		ChangeBatch: &r53types.ChangeBatch{
			Changes: []r53types.Change{{
				Action: action,
				ResourceRecordSet: &r53types.ResourceRecordSet{
					Name:            awssdk.String(b.domain),
					Type:            r53types.RRTypeCname,
					TTL:             awssdk.Int64(ttl),
					SetIdentifier:   awssdk.String(hostname),
					Weight:          awssdk.Int64(1),
					ResourceRecords: []r53types.ResourceRecord{{Value: awssdk.String(hostname)}},
				},
			}},
		},
	})
	return err
}

func (b *route53Base) registerHostname(ctx context.Context, hostname string) (bool, error) {
	records, err := b.getRecords(ctx)
	if err != nil {
		return false, err
	}
	for _, r := range records {
		if r.SetIdentifier != nil && *r.SetIdentifier == hostname {
			return false, nil
		}
	}
	ttl := b.ttl
	if len(records) > 0 && records[0].TTL != nil {
		ttl = *records[0].TTL
	}
	if err := b.changeRecord(ctx, r53types.ChangeActionCreate, hostname, ttl); err != nil {
		return false, err
	}
	return true, nil
}

func (b *route53Base) unregisterHostname(ctx context.Context, hostname string) (bool, error) {
	records, err := b.getRecords(ctx)
	if err != nil {
		return false, err
	}
	for _, r := range records {
		if r.SetIdentifier != nil && *r.SetIdentifier == hostname {
			recCopy := r
			if _, err := b.clients.Route53.ChangeResourceRecordSets(ctx, &route53.ChangeResourceRecordSetsInput{
				HostedZoneId: awssdk.String(b.hostedZoneID),
				ChangeBatch: &r53types.ChangeBatch{
					Changes: []r53types.Change{{
						Action:            r53types.ChangeActionDelete,
						ResourceRecordSet: &recCopy,
					}},
				},
			}); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, nil
}

// Route53SelfRegistrar registers/deregisters the current instance's public hostname as a weighted CNAME.
type Route53SelfRegistrar struct {
	route53Base
}

// NewRoute53SelfRegistrar creates a Route53SelfRegistrar.
func NewRoute53SelfRegistrar(clients *Clients, domain, hostedZoneID string, ttl int64, logger *slog.Logger) (*Route53SelfRegistrar, error) {
	base, err := newRoute53Base(clients, domain, hostedZoneID, ttl, logger)
	if err != nil {
		return nil, err
	}
	return &Route53SelfRegistrar{route53Base: base}, nil
}

func (r *Route53SelfRegistrar) Add(ctx context.Context) error {
	host, err := r.clients.currentPublicHostname(ctx)
	if err != nil {
		return err
	}
	changed, err := r.registerHostname(ctx, host)
	if err != nil {
		return err
	}
	if changed {
		r.logger.Info("registered Route53 CNAME", "resource", r.domain, "instance", host, "action", "register")
	}
	return nil
}

func (r *Route53SelfRegistrar) Remove(ctx context.Context) error {
	host, err := r.clients.currentPublicHostname(ctx)
	if err != nil {
		return err
	}
	changed, err := r.unregisterHostname(ctx, host)
	if err != nil {
		return err
	}
	if changed {
		r.logger.Info("removed Route53 CNAME", "resource", r.domain, "instance", host, "action", "remove")
	}
	return nil
}

func (r *Route53SelfRegistrar) Check(context.Context) (bool, string) { return true, "OK" }
func (r *Route53SelfRegistrar) Synchronize(context.Context, bool) error {
	return errors.New("synchronize not supported on Route53SelfRegisterer")
}

// Route53JobRegistrar synchronizes Route53 weighted CNAME records against a ProxySource.
type Route53JobRegistrar struct {
	route53Base
	src                  source.Source
	removeOtherInstances bool
}

// NewRoute53JobRegistrar creates a Route53JobRegistrar.
func NewRoute53JobRegistrar(clients *Clients, domain, hostedZoneID string, ttl int64, src source.Source, removeOther bool, logger *slog.Logger) (*Route53JobRegistrar, error) {
	if src == nil {
		return nil, errors.New("source must not be nil for Route53JobRegisterer")
	}
	base, err := newRoute53Base(clients, domain, hostedZoneID, ttl, logger)
	if err != nil {
		return nil, err
	}
	return &Route53JobRegistrar{
		route53Base:          base,
		src:                  src,
		removeOtherInstances: removeOther,
	}, nil
}

func (r *Route53JobRegistrar) Add(context.Context) error            { return errors.New("add not supported on Route53JobRegisterer") }
func (r *Route53JobRegistrar) Remove(context.Context) error         { return errors.New("remove not supported on Route53JobRegisterer") }
func (r *Route53JobRegistrar) Check(context.Context) (bool, string) { return true, "OK" }

func (r *Route53JobRegistrar) Synchronize(ctx context.Context, write bool) error {
	if err := r.src.Start(ctx); err != nil {
		return err
	}
	defer r.src.Stop()

	announced := make(map[string]struct{})
	for _, ep := range r.src.Endpoints() {
		announced[ep.Host] = struct{}{}
	}
	records, err := r.getRecords(ctx)
	if err != nil {
		return err
	}
	registeredByHost := make(map[string]r53types.ResourceRecordSet, len(records))
	effectiveTTL := r.ttl
	if len(records) > 0 && records[0].TTL != nil {
		effectiveTTL = *records[0].TTL
	}
	for _, rec := range records {
		if rec.SetIdentifier != nil {
			registeredByHost[*rec.SetIdentifier] = rec
		}
	}

	var changes []r53types.Change
	for host := range announced {
		if _, ok := registeredByHost[host]; !ok {
			r.logger.Info("synchronize register Route53 CNAME", "resource", r.domain, "instance", host, "write", write)
			if write {
				changes = append(changes, r53types.Change{
					Action: r53types.ChangeActionCreate,
					ResourceRecordSet: &r53types.ResourceRecordSet{
						Name:            awssdk.String(r.domain),
						Type:            r53types.RRTypeCname,
						TTL:             awssdk.Int64(effectiveTTL),
						SetIdentifier:   awssdk.String(host),
						Weight:          awssdk.Int64(1),
						ResourceRecords: []r53types.ResourceRecord{{Value: awssdk.String(host)}},
					},
				})
			}
		}
	}
	if r.removeOtherInstances {
		// Safety guard: refuse to wipe every DNS record if discovery returned zero instances.
		if len(announced) == 0 && len(registeredByHost) > 0 {
			return fmt.Errorf("refusing to remove all %d Route53 records for %s when announced host list is empty", len(registeredByHost), r.domain)
		}
		for host, rec := range registeredByHost {
			if _, ok := announced[host]; !ok {
				r.logger.Info("synchronize remove Route53 CNAME", "resource", r.domain, "instance", host, "write", write)
				if write {
					recCopy := rec
					changes = append(changes, r53types.Change{
						Action:            r53types.ChangeActionDelete,
						ResourceRecordSet: &recCopy,
					})
				}
			}
		}
	}
	if write && len(changes) > 0 {
		// Chunk at AWS Route53's 1000-change batch limit.
		const maxBatch = 1000
		for start := 0; start < len(changes); start += maxBatch {
			end := start + maxBatch
			if end > len(changes) {
				end = len(changes)
			}
			if _, err := r.clients.Route53.ChangeResourceRecordSets(ctx, &route53.ChangeResourceRecordSetsInput{
				HostedZoneId: awssdk.String(r.hostedZoneID),
				ChangeBatch:  &r53types.ChangeBatch{Changes: changes[start:end]},
			}); err != nil {
				return err
			}
		}
	}
	return nil
}
