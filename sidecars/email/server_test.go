package email

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	emailcontract "github.com/senumi-systems/undakit-engine/contract/sidecar/email/v1"
	maildelivery "github.com/senumi-systems/undakit-engine/internal/email"
)

type testSender struct {
	message *maildelivery.Message
	err     error
	calls   int
}

func (s *testSender) SendContext(_ context.Context, message *maildelivery.Message) error {
	s.calls++
	s.message = message
	return s.err
}

func newTestServer(t *testing.T, sender Sender, maxBytes int64) *Server {
	t.Helper()
	server, err := New(Config{
		Address:         "127.0.0.1:0",
		TenantID:        "tenant-a",
		ProviderID:      "sandbox",
		ServiceToken:    strings.Repeat("a", 32),
		TLSCertFile:     "unused-in-handler-test",
		TLSKeyFile:      "unused-in-handler-test",
		MaxRequestBytes: maxBytes,
	}, sender)
	if err != nil {
		t.Fatal(err)
	}
	return server
}

func TestSendAuthorizesAndBindsRequest(t *testing.T) {
	sender := &testSender{}
	handler := newTestServer(t, sender, 1<<20).Handler()
	request := emailcontract.SendRequest{
		DeliveryID: "tenant-a:job-1",
		TenantID:   "tenant-a",
		Provider:   "sandbox",
		To:         "person@example.test",
		Subject:    "Export ready",
		TextBody:   "Your export is ready.",
		Attachments: []emailcontract.Attachment{{
			Filename: "report.csv", ContentType: "text/csv", Data: []byte("id,name\n1,A\n"),
		}},
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		token  string
		change func(*emailcontract.SendRequest)
		status int
		code   string
	}{
		{name: "unauthenticated", status: http.StatusUnauthorized, code: emailcontract.ErrorUnauthenticated},
		{name: "binding denied", token: strings.Repeat("a", 32), change: func(r *emailcontract.SendRequest) { r.TenantID = "tenant-b" }, status: http.StatusForbidden, code: emailcontract.ErrorBindingDenied},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := append([]byte(nil), body...)
			if test.change != nil {
				changed := request
				test.change(&changed)
				payload, err = json.Marshal(changed)
				if err != nil {
					t.Fatal(err)
				}
			}
			req := httptest.NewRequest(http.MethodPost, emailcontract.SendPath, strings.NewReader(string(payload)))
			if test.token != "" {
				req.Header.Set("Authorization", "Bearer "+test.token)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != test.status {
				t.Fatalf("status = %d, want %d", response.Code, test.status)
			}
			var got emailcontract.ErrorResponse
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Code != test.code {
				t.Fatalf("error code = %q, want %q", got.Code, test.code)
			}
		})
	}
	if sender.calls != 0 {
		t.Fatalf("sender called %d times for unauthorized or unbound requests", sender.calls)
	}
}

func TestSendPassesMessageAndAttachment(t *testing.T) {
	sender := &testSender{}
	handler := newTestServer(t, sender, 1<<20).Handler()
	request := emailcontract.SendRequest{
		DeliveryID: "tenant-a:job-1",
		TenantID:   "tenant-a",
		Provider:   "sandbox",
		To:         "person@example.test",
		Subject:    "Export ready",
		TextBody:   "Your export is ready.",
		Attachments: []emailcontract.Attachment{{
			Filename: "report.csv", ContentType: "text/csv", Data: []byte("id,name\n1,A\n"),
		}},
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, emailcontract.SendPath, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	var result emailcontract.SendResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if !result.Accepted || result.MessageID != request.DeliveryID {
		t.Fatalf("response = %+v", result)
	}
	if sender.calls != 1 || sender.message == nil {
		t.Fatalf("sender calls = %d, message = %+v", sender.calls, sender.message)
	}
	if sender.message.To[0] != request.To || sender.message.Subject != request.Subject || sender.message.TextBody != request.TextBody {
		t.Fatalf("message fields were not preserved: %+v", sender.message)
	}
	if got := string(sender.message.Attachments[0].Data); got != string(request.Attachments[0].Data) {
		t.Fatalf("attachment = %q, want %q", got, request.Attachments[0].Data)
	}
}

func TestSendMapsSenderErrorToUnknownOutcome(t *testing.T) {
	sender := &testSender{err: errors.New("private smtp diagnostic")}
	handler := newTestServer(t, sender, 1<<20).Handler()
	body := `{"delivery_id":"tenant-a:job-1","tenant_id":"tenant-a","provider":"sandbox","to":"person@example.test","subject":"Export ready","text_body":"Ready"}`
	req := httptest.NewRequest(http.MethodPost, emailcontract.SendPath, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadGateway)
	}
	var got emailcontract.ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Code != emailcontract.ErrorOutcomeUnknown || strings.Contains(response.Body.String(), sender.err.Error()) {
		t.Fatalf("response leaked error or had wrong code: %+v", got)
	}
}

func TestSendRejectsOversizedAndUnknownFields(t *testing.T) {
	sender := &testSender{}
	handler := newTestServer(t, sender, 128).Handler()
	for _, body := range []string{
		strings.Repeat("x", 129),
		`{"delivery_id":"x","tenant_id":"tenant-a","provider":"sandbox","to":"person@example.test","subject":"x","text_body":"x","extra":"no"}`,
	} {
		req := httptest.NewRequest(http.MethodPost, emailcontract.SendPath, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != http.StatusRequestEntityTooLarge && response.Code != http.StatusBadRequest {
			t.Fatalf("status = %d for invalid body", response.Code)
		}
	}
	if sender.calls != 0 {
		t.Fatalf("sender called %d times for invalid request", sender.calls)
	}
}

func TestHealthAndReady(t *testing.T) {
	handler := newTestServer(t, &testSender{}, 0).Handler()
	for _, path := range []string{"/healthz", "/readyz"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Errorf("%s status = %d", path, response.Code)
		}
	}
}

func TestListenAndServeUsesTLSAndShutsDown(t *testing.T) {
	directory := t.TempDir()
	certificateFile, keyFile, certificate := writeTestCertificate(t, directory)
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	server, err := New(Config{
		Address:      address,
		TenantID:     "tenant-a",
		ProviderID:   "sandbox",
		ServiceToken: strings.Repeat("a", 32),
		TLSCertFile:  certificateFile,
		TLSKeyFile:   keyFile,
	}, &testSender{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe(ctx) }()
	trustedRoots := x509.NewCertPool()
	trustedRoots.AddCert(certificate)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: trustedRoots, MinVersion: tls.VersionTLS12}}}
	defer client.CloseIdleConnections()
	url := "https://" + address + "/readyz"
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, requestErr := client.Get(url)
		if requestErr == nil {
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("ready status = %d", response.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sidecar did not become ready: %v", requestErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("ListenAndServe shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sidecar did not shut down")
	}
}

func TestConfigFromEnvReadsMountedSecrets(t *testing.T) {
	directory := t.TempDir()
	tokenFile := filepath.Join(directory, "sidecar-token")
	passwordFile := filepath.Join(directory, "smtp-password")
	if err := os.WriteFile(tokenFile, []byte(strings.Repeat("s", 40)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passwordFile, []byte("smtp-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"UNDAKIT_EMAIL_SIDECAR_LISTEN_ADDR":        "127.0.0.1:9443",
		"UNDAKIT_EMAIL_SIDECAR_TENANT_ID":          "tenant-a",
		"UNDAKIT_EMAIL_SIDECAR_PROVIDER_ID":        "sandbox",
		"UNDAKIT_EMAIL_SIDECAR_TOKEN_FILE":         tokenFile,
		"UNDAKIT_EMAIL_SIDECAR_TLS_CERT":           "/run/tls/server.crt",
		"UNDAKIT_EMAIL_SIDECAR_TLS_KEY":            "/run/tls/server.key",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_HOST":          "smtp.example.test",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_FROM":          "exports@example.test",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD_FILE": passwordFile,
		"UNDAKIT_EMAIL_SIDECAR_SMTP_PORT":          "587",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_TLS_MODE":      "starttls",
	} {
		t.Setenv(key, value)
	}
	for _, key := range []string{"UNDAKIT_EMAIL_SIDECAR_TOKEN", "UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD", "UNDAKIT_EMAIL_SIDECAR_MAX_REQUEST_BYTES"} {
		t.Setenv(key, "")
	}
	config, smtpConfig, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if config.ServiceToken != strings.Repeat("s", 40) || config.TenantID != "tenant-a" || config.ProviderID != "sandbox" {
		t.Fatalf("sidecar config did not load expected binding")
	}
	if smtpConfig.Password != "smtp-secret" || smtpConfig.Host != "smtp.example.test" || smtpConfig.Port != 587 {
		t.Fatalf("SMTP config did not load expected mounted secret and settings")
	}
}

func writeTestCertificate(t *testing.T, directory string) (string, string, *x509.Certificate) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	certBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyBytes := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	certFile := filepath.Join(directory, "server.crt")
	keyFile := filepath.Join(directory, "server.key")
	if err := os.WriteFile(certFile, certBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile, certificate
}
