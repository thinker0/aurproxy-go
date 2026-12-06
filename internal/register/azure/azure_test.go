package azure

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v6"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v6"
)

func strPtr(s string) *string { return &s }
func boolPtr(b bool) *bool    { return &b }

type fakeAzureIMDS struct{ vmID string }

func (f fakeAzureIMDS) GetMetadata(context.Context, string) (string, error) { return f.vmID, nil }

type fakeCompute struct{ vms []*armcompute.VirtualMachine }

func (f fakeCompute) ListAllVMs(context.Context) ([]*armcompute.VirtualMachine, error) {
	return f.vms, nil
}

type fakeNetwork struct {
	nics   []*armnetwork.Interface
	lbs    []*armnetwork.LoadBalancer
	gws    []*armnetwork.ApplicationGateway
	saved  int
	lastRG string
}

func (f *fakeNetwork) ListAllNICs(context.Context) ([]*armnetwork.Interface, error) { return f.nics, nil }
func (f *fakeNetwork) SaveNIC(_ context.Context, rg, _ string, nic armnetwork.Interface) (*armnetwork.Interface, error) {
	f.saved++
	f.lastRG = rg
	cp := nic
	for i := range f.nics {
		if *f.nics[i].ID == *nic.ID {
			f.nics[i] = &cp
		}
	}
	return &cp, nil
}
func (f *fakeNetwork) ListAllLoadBalancers(context.Context) ([]*armnetwork.LoadBalancer, error) {
	return f.lbs, nil
}
func (f *fakeNetwork) ListAllAppGateways(context.Context) ([]*armnetwork.ApplicationGateway, error) {
	return f.gws, nil
}

func TestAzureLBSelfRegistrarAddAndRemove(t *testing.T) {
	nicID := "/subscriptions/sub-1/resourceGroups/rg-prod/providers/Microsoft.Network/networkInterfaces/nic-1"
	poolID := "/subscriptions/sub-1/resourceGroups/rg-prod/providers/Microsoft.Network/loadBalancers/lb-1/backendAddressPools/pool-1"

	netMock := &fakeNetwork{
		nics: []*armnetwork.Interface{{
			ID:   strPtr(nicID),
			Name: strPtr("nic-1"),
			Properties: &armnetwork.InterfacePropertiesFormat{
				Primary: boolPtr(true),
				IPConfigurations: []*armnetwork.InterfaceIPConfiguration{{
					Properties: &armnetwork.InterfaceIPConfigurationPropertiesFormat{},
				}},
			},
		}},
		lbs: []*armnetwork.LoadBalancer{{
			Name: strPtr("lb-1"),
			Properties: &armnetwork.LoadBalancerPropertiesFormat{
				BackendAddressPools: []*armnetwork.BackendAddressPool{{ID: strPtr(poolID)}},
			},
		}},
	}
	clients := &Clients{
		IMDS: fakeAzureIMDS{vmID: "vm-guid-1"},
		Compute: fakeCompute{vms: []*armcompute.VirtualMachine{{
			Properties: &armcompute.VirtualMachineProperties{
				VMID: strPtr("vm-guid-1"),
				NetworkProfile: &armcompute.NetworkProfile{
					NetworkInterfaces: []*armcompute.NetworkInterfaceReference{{ID: strPtr(nicID)}},
				},
			},
		}}},
		Network: netMock,
	}

	reg, err := NewLBSelfRegistrar(clients, []string{"lb-1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Add(context.Background()); err != nil {
		t.Fatalf("Add failed: %v", err)
	}
	if netMock.saved != 1 || netMock.lastRG != "rg-prod" {
		t.Fatalf("expected 1 save in rg-prod, got saved=%d rg=%s", netMock.saved, netMock.lastRG)
	}
	// Idempotent second Add -> no save.
	if err := reg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	if netMock.saved != 1 {
		t.Fatalf("expected idempotent Add, got saved=%d", netMock.saved)
	}
	// Remove -> drops pool and saves.
	if err := reg.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	if netMock.saved != 2 {
		t.Fatalf("expected save on Remove, got saved=%d", netMock.saved)
	}
	if len(netMock.nics[0].Properties.IPConfigurations[0].Properties.LoadBalancerBackendAddressPools) != 0 {
		t.Fatalf("expected empty backend pools after Remove")
	}
}

func TestAzureGatewayRegistrarAndCachedHealthCheck(t *testing.T) {
	nicID := "/subscriptions/sub-1/resourceGroups/rg-prod/providers/Microsoft.Network/networkInterfaces/nic-gw"
	poolID := "/subscriptions/sub-1/resourceGroups/rg-prod/providers/Microsoft.Network/applicationGateways/gw-1/backendAddressPools/pool-gw"

	netMock := &fakeNetwork{
		nics: []*armnetwork.Interface{{
			ID:   strPtr(nicID),
			Name: strPtr("nic-gw"),
			Properties: &armnetwork.InterfacePropertiesFormat{
				Primary: boolPtr(true),
				IPConfigurations: []*armnetwork.InterfaceIPConfiguration{{
					Properties: &armnetwork.InterfaceIPConfigurationPropertiesFormat{},
				}},
			},
		}},
		gws: []*armnetwork.ApplicationGateway{{
			Name: strPtr("gw-1"),
			Properties: &armnetwork.ApplicationGatewayPropertiesFormat{
				BackendAddressPools: []*armnetwork.ApplicationGatewayBackendAddressPool{{ID: strPtr(poolID)}},
			},
		}},
	}
	clients := &Clients{
		IMDS: fakeAzureIMDS{vmID: "vm-guid-gw"},
		Compute: fakeCompute{vms: []*armcompute.VirtualMachine{{
			Properties: &armcompute.VirtualMachineProperties{
				VMID: strPtr("vm-guid-gw"),
				NetworkProfile: &armcompute.NetworkProfile{
					NetworkInterfaces: []*armcompute.NetworkInterfaceReference{{ID: strPtr(nicID)}},
				},
			},
		}}},
		Network: netMock,
	}

	reg, err := NewGatewaySelfRegistrar(clients, []string{"gw-1"}, 60, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	reg.nowFn = func() time.Time { return now }

	// Before Add -> Check must return false.
	if ok, _ := reg.Check(context.Background()); ok {
		t.Fatalf("expected Check=false before Add")
	}
	if err := reg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Since lastResult was false, Check re-evaluates immediately -> true.
	if ok, _ := reg.Check(context.Background()); !ok {
		t.Fatalf("expected Check=true after Add")
	}
	// Remove pool -> within refreshInterval (30s < 60s), cached true is returned.
	if err := reg.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	if ok, _ := reg.Check(context.Background()); !ok {
		t.Fatalf("expected cached Check=true within refresh interval")
	}
	// After refreshInterval (70s >= 60s) -> re-evaluates -> false.
	now = now.Add(40 * time.Second)
	if ok, _ := reg.Check(context.Background()); ok {
		t.Fatalf("expected Check=false after refresh interval")
	}
}

func TestAzureHTTPIMDSClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata") != "true" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte("1234-5678-vmid\n"))
	}))
	defer srv.Close()

	client := NewHTTPIMDSClient(srv.URL + "/%s")
	val, err := client.GetMetadata(context.Background(), "compute/vmId")
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}
	if val != "1234-5678-vmid" {
		t.Fatalf("unexpected vmId %q", val)
	}
}
