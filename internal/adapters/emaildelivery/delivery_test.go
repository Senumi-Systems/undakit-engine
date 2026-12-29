package emaildelivery

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/senumi-systems/undakit-engine/contract/sidecar/email/v1"
	"github.com/senumi-systems/undakit-engine/internal/email"
	"github.com/senumi-systems/undakit-engine/internal/emailjobs"
)

func TestLocalSendPreservesAttachment(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	message := make(chan string, 1)
	go serveSMTPOnce(listener, message)
	address, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	var portNumber int
	if _, err := fmt.Sscan(port, &portNumber); err != nil {
		t.Fatal(err)
	}
	delivery := NewLocal(email.NewSender(&email.Config{
		Host:    address,
		Port:    portNumber,
		From:    "engine@example.test",
		TLSMode: "plain",
	}))
	err = delivery.Send(context.Background(), emailjobs.DeliveryRequest{
		DeliveryID: "tenant-a-job-a",
		TenantID:   "tenant-a",
		To:         "user@example.test",
		Subject:    "Export ready",
		TextBody:   "Attached is your export.",
		Attachments: []emailjobs.Attachment{{
			Filename:    "export.csv",
			ContentType: "text/csv",
			Data:        []byte("id,name\n1,Widget\n"),
		}},
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case got := <-message:
		if !strings.Contains(got, "user@example.test") || !strings.Contains(got, "Export ready") || !strings.Contains(got, "Attached is your export.") || !strings.Contains(got, "export.csv") || !strings.Contains(got, "aWQsbmFtZQoxLFdpZGdldAo=") {
			t.Fatalf("SMTP message omitted delivery content: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SMTP server did not receive message")
	}
}

func serveSMTPOnce(listener net.Listener, message chan<- string) {
	conn, err := listener.Accept()
	if err != nil {
		message <- ""
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(conn)
	write := func(value string) { _, _ = fmt.Fprint(conn, value) }
	write("220 localhost ESMTP\r\n")
	var data strings.Builder
	inData := false
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			message <- data.String()
			return
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "EHLO ") || strings.HasPrefix(line, "HELO "):
			write("250-localhost\r\n250 OK\r\n")
		case strings.HasPrefix(line, "MAIL FROM:") || strings.HasPrefix(line, "RCPT TO:"):
			write("250 OK\r\n")
		case line == "DATA":
			write("354 send content\r\n")
			inData = true
		case inData && line == ".":
			write("250 queued\r\n")
			message <- data.String()
			return
		case line == "QUIT":
			write("221 bye\r\n")
			return
		default:
			if inData {
				data.WriteString(line)
				data.WriteByte('\n')
			}
			write("250 OK\r\n")
		}
	}
}

func TestRemoteSendUsesVersionedContractAndBearerToken(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != v1.SendPath {
			t.Errorf("path = %q, want %q", r.URL.Path, v1.SendPath)
		}
		if r.Header.Get("Authorization") != "Bearer private-token" {
			t.Errorf("unexpected authorization header")
		}
		var request v1.SendRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if request.DeliveryID != "tenant-a-job-a" || request.TenantID != "tenant-a" || request.Provider != "smtp-a" || request.To != "user@example.test" {
			t.Errorf("unexpected delivery request: %+v", request)
		}
		if got := string(request.Attachments[0].Data); got != "id,name\n1,Widget\n" {
			t.Errorf("attachment data = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v1.SendResponse{MessageID: request.DeliveryID, Accepted: true})
	}))
	defer server.Close()

	delivery := remoteForTest(t, server.URL, server.Client())
	if err := delivery.Send(context.Background(), sampleDelivery()); err != nil {
		t.Fatalf("Send: %v", err)
	}
}

func TestRemoteSendRejectsAnotherTenantBeforeNetworkCall(t *testing.T) {
	called := false
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer server.Close()
	delivery := remoteForTest(t, server.URL, server.Client())
	request := sampleDelivery()
	request.TenantID = "tenant-b"
	err := delivery.Send(context.Background(), request)
	if err == nil {
		t.Fatal("Send unexpectedly succeeded")
	}
	if called {
		t.Fatal("sidecar was called for an unbound tenant")
	}
	remoteErr, ok := err.(*RemoteError)
	if !ok || remoteErr.Code != "tenant_not_allowed" {
		t.Fatalf("error = %#v, want tenant_not_allowed", err)
	}
}

func TestRemoteSendDoesNotFollowRedirect(t *testing.T) {
	redirected := false
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	delivery := remoteForTest(t, source.URL, source.Client())
	err := delivery.Send(context.Background(), sampleDelivery())
	if err == nil {
		t.Fatal("Send unexpectedly treated redirect as success")
	}
	if redirected {
		t.Fatal("remote adapter followed redirect")
	}
}

func TestRemoteSendMapsUnknownOutcome(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(v1.ErrorResponse{Code: v1.ErrorOutcomeUnknown})
	}))
	defer server.Close()
	delivery := remoteForTest(t, server.URL, server.Client())
	err := delivery.Send(context.Background(), sampleDelivery())
	remoteErr, ok := err.(*RemoteError)
	if !ok || !remoteErr.Ambiguous || remoteErr.Code != v1.ErrorOutcomeUnknown {
		t.Fatalf("error = %#v, want ambiguous outcome_unknown", err)
	}
}

func TestRemoteSendDoesNotRetryAfterLostReply(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload v1.SendRequest
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode delivery: %v", err)
			return
		}
		calls.Add(1)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("interrupt delivery reply: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()
	delivery := remoteForTest(t, server.URL, server.Client())
	err := delivery.Send(t.Context(), sampleDelivery())
	remoteErr, ok := err.(*RemoteError)
	if !ok || !remoteErr.Ambiguous || remoteErr.Code != v1.ErrorOutcomeUnknown {
		t.Fatalf("error = %#v, want ambiguous outcome_unknown", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("delivery calls = %d, want one", got)
	}
}

func TestNewRemoteRequiresHTTPS(t *testing.T) {
	_, err := NewRemote(RemoteConfig{
		Endpoint: "http://email.internal", Token: "secret", ProviderID: "smtp-a", AllowedTenantID: "tenant-a",
	})
	if err == nil {
		t.Fatal("NewRemote unexpectedly accepted a plaintext endpoint")
	}
}

func TestNewRemoteRequiresExplicitTenantBinding(t *testing.T) {
	_, err := NewRemote(RemoteConfig{Endpoint: "https://email.internal", Token: "secret", ProviderID: "smtp-a"})
	if err == nil {
		t.Fatal("NewRemote unexpectedly accepted missing tenant binding")
	}
}

func remoteForTest(t *testing.T, endpoint string, client *http.Client) *Remote {
	t.Helper()
	delivery, err := NewRemote(RemoteConfig{
		Endpoint:        endpoint,
		Token:           "private-token",
		ProviderID:      "smtp-a",
		AllowedTenantID: "tenant-a",
		Client:          client,
	})
	if err != nil {
		t.Fatal(err)
	}
	return delivery
}

func sampleDelivery() emailjobs.DeliveryRequest {
	return emailjobs.DeliveryRequest{
		DeliveryID: "tenant-a-job-a",
		TenantID:   "tenant-a",
		To:         "user@example.test",
		Subject:    "Export ready",
		TextBody:   "Attached is your export.",
		Attachments: []emailjobs.Attachment{{
			Filename:    "export.csv",
			ContentType: "text/csv",
			Data:        []byte("id,name\n1,Widget\n"),
		}},
	}
}
