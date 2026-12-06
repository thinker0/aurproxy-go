package azure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v6"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v6"
)

const (
	defaultAzureIMDSBase = "http://169.254.169.254/metadata/instance/%s?api-version=2017-08-01&format=text"
	maxAzureIMDSBytes    = 64 << 10
)

var armResourceIDRe = regexp.MustCompile(`(?i)/subscriptions/([^/]+)/resourceGroups/([^/]+)(?:/|$)`)

// IMDSAPI fetches Azure Instance Metadata Service fields.
type IMDSAPI interface {
	GetMetadata(ctx context.Context, path string) (string, error)
}

// ComputeAPI abstracts Azure VM listing.
type ComputeAPI interface {
	ListAllVMs(ctx context.Context) ([]*armcompute.VirtualMachine, error)
}

// NetworkAPI abstracts Azure NIC, LoadBalancer, and ApplicationGateway operations.
type NetworkAPI interface {
	ListAllNICs(ctx context.Context) ([]*armnetwork.Interface, error)
	SaveNIC(ctx context.Context, resourceGroup, nicName string, nic armnetwork.Interface) (*armnetwork.Interface, error)
	ListAllLoadBalancers(ctx context.Context) ([]*armnetwork.LoadBalancer, error)
	ListAllAppGateways(ctx context.Context) ([]*armnetwork.ApplicationGateway, error)
}

// Clients bundles Azure IMDS, Compute, and Network clients.
type Clients struct {
	IMDS    IMDSAPI
	Compute ComputeAPI
	Network NetworkAPI
}

type httpIMDSClient struct {
	baseFormat string
	client     *http.Client
}

// NewHTTPIMDSClient creates an Azure IMDS HTTP client that explicitly bypasses HTTP_PROXY.
func NewHTTPIMDSClient(baseFormat string) IMDSAPI {
	if baseFormat == "" {
		baseFormat = defaultAzureIMDSBase
	}
	return &httpIMDSClient{
		baseFormat: baseFormat,
		client: &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				Proxy: nil, // Ignore HTTP_PROXY for link-local IMDS
			},
		},
	}
}

func (c *httpIMDSClient) GetMetadata(ctx context.Context, identifier string) (string, error) {
	url := fmt.Sprintf(c.baseFormat, identifier)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata", "true")
	resp, err := c.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAzureIMDSBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("azure IMDS returned status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAzureIMDSBytes))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

type realComputeClient struct {
	client *armcompute.VirtualMachinesClient
}

func (c *realComputeClient) ListAllVMs(ctx context.Context) ([]*armcompute.VirtualMachine, error) {
	var vms []*armcompute.VirtualMachine
	pager := c.client.NewListAllPager(nil)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		vms = append(vms, page.Value...)
	}
	return vms, nil
}

type realNetworkClient struct {
	nics   *armnetwork.InterfacesClient
	lbs    *armnetwork.LoadBalancersClient
	appgws *armnetwork.ApplicationGatewaysClient
}

func (c *realNetworkClient) ListAllNICs(ctx context.Context) ([]*armnetwork.Interface, error) {
	var nics []*armnetwork.Interface
	pager := c.nics.NewListAllPager(nil)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		nics = append(nics, page.Value...)
	}
	return nics, nil
}

func (c *realNetworkClient) SaveNIC(ctx context.Context, resourceGroup, nicName string, nic armnetwork.Interface) (*armnetwork.Interface, error) {
	poller, err := c.nics.BeginCreateOrUpdate(ctx, resourceGroup, nicName, nic, nil)
	if err != nil {
		return nil, err
	}
	resp, err := poller.PollUntilDone(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &resp.Interface, nil
}

func (c *realNetworkClient) ListAllLoadBalancers(ctx context.Context) ([]*armnetwork.LoadBalancer, error) {
	var lbs []*armnetwork.LoadBalancer
	pager := c.lbs.NewListAllPager(nil)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		lbs = append(lbs, page.Value...)
	}
	return lbs, nil
}

func (c *realNetworkClient) ListAllAppGateways(ctx context.Context) ([]*armnetwork.ApplicationGateway, error) {
	var gws []*armnetwork.ApplicationGateway
	pager := c.appgws.NewListAllPager(nil)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		gws = append(gws, page.Value...)
	}
	return gws, nil
}

// NewClients initializes Azure ARM Compute & Network clients.
// Uses ClientSecretCredential if tenant/client/secret are supplied, otherwise DefaultAzureCredential.
func NewClients(subscriptionID, tenantID, clientID, clientSecret string) (*Clients, error) {
	if subscriptionID == "" {
		return nil, fmt.Errorf("'subscription_id' required for Azure registrar")
	}
	hasAnyStatic := clientID != "" || clientSecret != "" || tenantID != ""
	hasAllStatic := clientID != "" && clientSecret != "" && tenantID != ""
	if hasAnyStatic && !hasAllStatic {
		return nil, fmt.Errorf("Azure static credentials require all of 'tenant_id', 'client_id', and 'client_secret'")
	}
	var cred azcore.TokenCredential
	var err error
	if hasAllStatic {
		cred, err = azidentity.NewClientSecretCredential(tenantID, clientID, clientSecret, nil)
	} else {
		cred, err = azidentity.NewDefaultAzureCredential(nil)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to initialize Azure credentials: %w", err)
	}

	vmClient, err := armcompute.NewVirtualMachinesClient(subscriptionID, cred, nil)
	if err != nil {
		return nil, err
	}
	nicClient, err := armnetwork.NewInterfacesClient(subscriptionID, cred, nil)
	if err != nil {
		return nil, err
	}
	lbClient, err := armnetwork.NewLoadBalancersClient(subscriptionID, cred, nil)
	if err != nil {
		return nil, err
	}
	gwClient, err := armnetwork.NewApplicationGatewaysClient(subscriptionID, cred, nil)
	if err != nil {
		return nil, err
	}

	return &Clients{
		IMDS:    NewHTTPIMDSClient(""),
		Compute: &realComputeClient{client: vmClient},
		Network: &realNetworkClient{nics: nicClient, lbs: lbClient, appgws: gwClient},
	}, nil
}

func extractResourceGroup(resourceID string) (string, error) {
	m := armResourceIDRe.FindStringSubmatch(resourceID)
	if len(m) < 3 || m[2] == "" {
		return "", fmt.Errorf("unable to extract resourceGroup from Azure ID %q", resourceID)
	}
	return m[2], nil
}
