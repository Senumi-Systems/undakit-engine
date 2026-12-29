package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/senumi-systems/undakit-engine/internal/adapters/emaildelivery"
	"github.com/senumi-systems/undakit-engine/internal/email"
)

func TestExportEmailSidecarSelectsOnlyConfiguredTenant(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	candidate, err := newExportEmailSidecar(ExportEmailSidecarConfig{
		Endpoint: "https://email-sidecar:9443", TenantID: "tenant-a", ProviderID: "export-smtp", TokenFile: token,
	})
	if err != nil {
		t.Fatal(err)
	}
	mailer := email.NewSender(&email.Config{Host: "smtp.example.test"})
	if _, ok := candidate.forTenant("tenant-a", nil).(*emaildelivery.Remote); !ok {
		t.Fatal("selected tenant did not receive the sidecar")
	}
	if _, ok := candidate.forTenant("tenant-b", mailer).(*emaildelivery.Local); !ok {
		t.Fatal("other tenant did not retain local SMTP")
	}
	if candidate.forTenant("tenant-b", nil) != nil {
		t.Fatal("other tenant unexpectedly received email delivery")
	}
}

func TestExportEmailSidecarRejectsPartialOrInsecureConfig(t *testing.T) {
	for _, cfg := range []ExportEmailSidecarConfig{
		{TenantID: "tenant-a"},
		{Endpoint: "http://email-sidecar:9443", TenantID: "tenant-a", ProviderID: "email"},
		{Endpoint: "https://email-sidecar:9443", TenantID: "tenant-a", ProviderID: "email"},
	} {
		if _, err := newExportEmailSidecar(cfg); err == nil {
			t.Fatal("invalid sidecar configuration accepted")
		}
	}
}
