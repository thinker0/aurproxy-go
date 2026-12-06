//go:build !noazure

package register

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/thinker0/aurproxy-go/internal/config"
	azreg "github.com/thinker0/aurproxy-go/internal/register/azure"
	"github.com/thinker0/aurproxy-go/internal/source"
)

func init() {
	RegisterProvider([]string{
		"tellapart.aurproxy.register.azurelb.AzureLbSelfRegisterer",
		"AzureLbSelfRegisterer",
		"azure_lb_self",
	}, func(_ context.Context, args map[string]string, _ source.Source, logger *slog.Logger) (Registrar, error) {
		clients, err := azreg.NewClients(args["subscription_id"], args["tenant_id"], args["client_id"], args["client_secret"])
		if err != nil {
			return nil, err
		}
		return azreg.NewLBSelfRegistrar(clients, splitCSV(args["lb_names"]), logger)
	})

	RegisterProvider([]string{
		"tellapart.aurproxy.register.azurelb.AzureGatewaySelfRegisterer",
		"AzureGatewaySelfRegisterer",
		"azure_gateway_self",
	}, func(_ context.Context, args map[string]string, _ source.Source, logger *slog.Logger) (Registrar, error) {
		clients, err := azreg.NewClients(args["subscription_id"], args["tenant_id"], args["client_id"], args["client_secret"])
		if err != nil {
			return nil, err
		}
		refreshSecs := 0
		if args["refresh_interval"] != "" {
			v, err := config.ToInt(args["refresh_interval"])
			if err != nil {
				return nil, fmt.Errorf("invalid refresh_interval %q: %w", args["refresh_interval"], err)
			}
			refreshSecs = v
		}
		return azreg.NewGatewaySelfRegistrar(clients, splitCSV(args["lb_names"]), refreshSecs, logger)
	})
}
