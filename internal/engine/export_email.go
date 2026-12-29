package engine

import (
	"errors"

	"github.com/senumi-systems/undakit-engine/internal/adapters/emaildelivery"
	"github.com/senumi-systems/undakit-engine/internal/email"
	"github.com/senumi-systems/undakit-engine/internal/emailjobs"
)

// ExportEmailSidecarConfig opts one tenant into the private export delivery provider.
// An empty configuration retains the existing SMTP behavior for all tenants.
type ExportEmailSidecarConfig struct {
	Endpoint   string
	TenantID   string
	ProviderID string
	TokenFile  string
	CAFile     string
}

type exportEmailSidecar struct {
	tenantID string
	delivery emailjobs.Delivery
}

func newExportEmailSidecar(cfg ExportEmailSidecarConfig) (exportEmailSidecar, error) {
	if cfg == (ExportEmailSidecarConfig{}) {
		return exportEmailSidecar{}, nil
	}
	if cfg.ProviderID == "" {
		return exportEmailSidecar{}, errors.New("sidecar provider ID is required")
	}
	endpoint := sidecarEndpointConfig{Endpoint: cfg.Endpoint, TenantID: cfg.TenantID, TokenFile: cfg.TokenFile, CAFile: cfg.CAFile}
	client, token, err := endpoint.connect()
	if err != nil {
		return exportEmailSidecar{}, err
	}
	delivery, err := emaildelivery.NewRemote(emaildelivery.RemoteConfig{
		Endpoint: cfg.Endpoint, Token: token,
		ProviderID: cfg.ProviderID, AllowedTenantID: cfg.TenantID, Client: client,
	})
	if err != nil {
		return exportEmailSidecar{}, err
	}
	return exportEmailSidecar{tenantID: cfg.TenantID, delivery: delivery}, nil
}

func (s exportEmailSidecar) forTenant(tenantID string, smtp *email.Sender) emailjobs.Delivery {
	if s.delivery != nil && s.tenantID == tenantID {
		return s.delivery
	}
	if smtp.Configured() {
		return emaildelivery.NewLocal(smtp)
	}
	return nil
}
