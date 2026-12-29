package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/mattn/go-sqlite3"
	"github.com/senumi-systems/undakit-engine/contract"
	"github.com/senumi-systems/undakit-engine/internal/adapters/emaildelivery"
	kdb "github.com/senumi-systems/undakit-engine/internal/db"
	"github.com/senumi-systems/undakit-engine/internal/doctype"
	"github.com/senumi-systems/undakit-engine/internal/email"
	"github.com/senumi-systems/undakit-engine/internal/emailjobs"
	"github.com/senumi-systems/undakit-engine/internal/orm"
	"github.com/senumi-systems/undakit-engine/internal/policy"
	sidecaremail "github.com/senumi-systems/undakit-engine/sidecars/email"
)

type captureEmailSender struct {
	received chan *email.Message
}

func (s captureEmailSender) SendContext(_ context.Context, message *email.Message) error {
	copy := *message
	copy.To = append([]string(nil), message.To...)
	copy.Attachments = append([]email.Attachment(nil), message.Attachments...)
	for i := range copy.Attachments {
		copy.Attachments[i].Data = append([]byte(nil), message.Attachments[i].Data...)
	}
	s.received <- &copy
	return nil
}

func TestReportExportQueuesAndDeliversThroughSidecar(t *testing.T) {
	const tenant, site, actor = "tenant-export", "export.example.test", "exporter"
	const csv = "name,count\nexample,42\n"
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	dialect := kdb.Resolve("libsql")
	store, err := emailjobs.NewStore(db, dialect)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(t.Context()); err != nil {
		t.Fatal(err)
	}

	received := make(chan *email.Message, 1)
	server, err := sidecaremail.New(sidecaremail.Config{
		Address: "127.0.0.1:0", TenantID: tenant, ProviderID: "export-smtp",
		ServiceToken: strings.Repeat("x", 32), TLSCertFile: "test-cert", TLSKeyFile: "test-key",
	}, captureEmailSender{received: received})
	if err != nil {
		t.Fatal("create sidecar:", err)
	}
	sidecar := httptest.NewTLSServer(server.Handler())
	defer sidecar.Close()
	delivery, err := emaildelivery.NewRemote(emaildelivery.RemoteConfig{
		Endpoint: sidecar.URL, Token: strings.Repeat("x", 32), ProviderID: "export-smtp",
		AllowedTenantID: tenant, Client: sidecar.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	reg := doctype.NewRegistry()
	h := NewHandler(reg, &orm.TxManager{DB: db, Registry: reg, Dialect: dialect})
	execution, err := policy.NewVerifiedExecution(tenant, contract.ActorContext{
		PrincipalID: actor, PrincipalType: contract.PrincipalHuman, Site: site,
	})
	if err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set("site_name", site)
		c.Set("site_id", tenant)
		c.Set("policy_execution", execution)
		c.Set("site_runtime_services", SiteRuntimeService{ExportEmailEnabled: true})
	})
	router.POST("/reports/export", h.HandleReportExport)
	router.GET("/reports/export/:id", h.HandleExportStatus)
	export := httptest.NewRequest(http.MethodPost, "/reports/export", strings.NewReader(
		`{"title":"Demo","recipient":"test@example.test","csv":"name,count\nexample,42\n"}`,
	))
	export.Header.Set("Content-Type", "application/json")
	queued := httptest.NewRecorder()
	router.ServeHTTP(queued, export)
	var response struct{ Data exportJobResponse }
	if queued.Code != http.StatusAccepted || json.Unmarshal(queued.Body.Bytes(), &response) != nil || response.Data.ID == "" {
		t.Fatalf("enqueue: %d %s", queued.Code, queued.Body.String())
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan error, 1)
	worker := &emailjobs.Worker{Store: store, Site: site, TenantID: tenant, Delivery: delivery, PollInterval: 10 * time.Millisecond}
	go func() { done <- worker.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case message := <-received:
		if len(message.To) != 1 || message.To[0] != "test@example.test" || message.Subject != "Report: Demo" || strings.TrimSpace(message.TextBody) != "Your Demo report is attached." || len(message.Attachments) != 1 {
			t.Fatalf("unexpected delivered message: %+v", message)
		}
		attachment := message.Attachments[0]
		if attachment.Filename != "demo-export.csv" || attachment.ContentType != "text/csv; charset=utf-8" || string(attachment.Data) != csv {
			t.Fatalf("unexpected delivered attachment metadata or bytes: %+v", attachment)
		}
	case <-ctx.Done():
		t.Fatal("worker did not send the queued export")
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		status := httptest.NewRecorder()
		router.ServeHTTP(status, httptest.NewRequest(http.MethodGet, "/reports/export/"+response.Data.ID, nil))
		if status.Code != http.StatusOK || json.Unmarshal(status.Body.Bytes(), &response) != nil {
			t.Fatalf("status: %d %s", status.Code, status.Body.String())
		}
		if response.Data.Status == "sent" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("export status did not reach sent, got %q", response.Data.Status)
		case <-tick.C:
		}
	}
}
