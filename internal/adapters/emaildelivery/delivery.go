// Package emaildelivery adapts the export worker's delivery port to local SMTP
// or to the private email sidecar RPC contract.
package emaildelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/senumi-systems/undakit-engine/contract/sidecar/email/v1"
	"github.com/senumi-systems/undakit-engine/internal/email"
	"github.com/senumi-systems/undakit-engine/internal/emailjobs"
)

const defaultRequestTimeout = 10 * time.Second

// Local sends deliveries through the Engine's existing SMTP sender.
type Local struct {
	sender *email.Sender
}

// NewLocal returns an adapter that preserves the existing SMTP behavior.
func NewLocal(sender *email.Sender) *Local {
	return &Local{sender: sender}
}

// Send adapts one worker delivery to the existing SMTP message format.
func (l *Local) Send(ctx context.Context, delivery emailjobs.DeliveryRequest) error {
	if l == nil || l.sender == nil {
		return errors.New("local email delivery sender is required")
	}
	attachments := make([]email.Attachment, len(delivery.Attachments))
	for i, attachment := range delivery.Attachments {
		attachments[i] = email.Attachment{
			Filename:    attachment.Filename,
			ContentType: attachment.ContentType,
			Data:        append([]byte(nil), attachment.Data...),
		}
	}
	return l.sender.SendContext(ctx, &email.Message{
		To:          []string{delivery.To},
		Subject:     delivery.Subject,
		TextBody:    delivery.TextBody,
		Attachments: attachments,
	})
}

// RemoteConfig configures one private sidecar binding. A client transport can
// supply a private CA and client certificate. The adapter copies the client,
// disables redirects and bounds each request.
type RemoteConfig struct {
	Endpoint        string
	Token           string
	ProviderID      string
	AllowedTenantID string
	Timeout         time.Duration
	Client          *http.Client
}

// RemoteError describes a sidecar response without including message content.
type RemoteError struct {
	Code      string
	Status    int
	Ambiguous bool
}

func (e *RemoteError) Error() string {
	if e == nil {
		return "email sidecar request failed"
	}
	if e.Code != "" {
		return fmt.Sprintf("email sidecar %s (HTTP %d)", e.Code, e.Status)
	}
	return fmt.Sprintf("email sidecar returned HTTP %d", e.Status)
}

// Remote implements the worker delivery port over the versioned private RPC.
type Remote struct {
	endpoint string
	token    string
	provider string
	tenantID string
	client   *http.Client
}

// NewRemote validates and pins a sidecar endpoint and its tenant/provider
// binding. The optional client's transport retains custom TLS configuration.
func NewRemote(cfg RemoteConfig) (*Remote, error) {
	endpoint, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || endpoint == nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, errors.New("email sidecar endpoint must be an HTTPS URL without credentials, query, or fragment")
	}
	if cfg.Token == "" || cfg.ProviderID == "" || cfg.AllowedTenantID == "" {
		return nil, errors.New("email sidecar token, provider, and allowed tenant are required")
	}
	if endpoint.Path == "" || endpoint.Path == "/" {
		endpoint.Path = "/v1/send"
	} else {
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/v1/send"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	client := &http.Client{}
	if cfg.Client != nil {
		*client = *cfg.Client
	}
	client.Timeout = timeout
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Remote{
		endpoint: endpoint.String(),
		token:    cfg.Token,
		provider: cfg.ProviderID,
		tenantID: cfg.AllowedTenantID,
		client:   client,
	}, nil
}

// Send sends exactly one request. It does not follow redirects or retry because
// the sidecar or provider may have accepted the message before a failure.
func (r *Remote) Send(ctx context.Context, delivery emailjobs.DeliveryRequest) error {
	if r == nil || r.client == nil {
		return errors.New("remote email delivery is not configured")
	}
	if delivery.TenantID != r.tenantID {
		return &RemoteError{Code: "tenant_not_allowed", Status: http.StatusForbidden}
	}
	request := v1.SendRequest{
		DeliveryID:  delivery.DeliveryID,
		TenantID:    delivery.TenantID,
		Provider:    r.provider,
		To:          delivery.To,
		Subject:     delivery.Subject,
		TextBody:    delivery.TextBody,
		Attachments: mapAttachments(delivery.Attachments),
	}
	if err := request.Validate(); err != nil {
		return &RemoteError{Code: "invalid_request", Status: http.StatusBadRequest}
	}
	return r.send(ctx, request)
}

func (r *Remote) send(ctx context.Context, request v1.SendRequest) error {
	body, err := json.Marshal(request)
	if err != nil {
		return &RemoteError{Code: "invalid_request", Status: http.StatusBadRequest}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(body))
	if err != nil {
		return &RemoteError{Code: "invalid_request", Status: http.StatusBadRequest}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+r.token)
	resp, err := r.client.Do(req)
	if err != nil {
		return &RemoteError{Code: v1.ErrorOutcomeUnknown, Ambiguous: true}
	}
	defer resp.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
	if err != nil || len(responseBody) > 64*1024 {
		return &RemoteError{Code: v1.ErrorOutcomeUnknown, Status: resp.StatusCode, Ambiguous: true}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var sidecarError v1.ErrorResponse
		_ = json.Unmarshal(responseBody, &sidecarError)
		return remoteStatusError(resp.StatusCode, sidecarError.Code)
	}
	var result v1.SendResponse
	if err := json.Unmarshal(responseBody, &result); err != nil || !result.Accepted || result.MessageID == "" {
		return &RemoteError{Code: v1.ErrorOutcomeUnknown, Status: resp.StatusCode, Ambiguous: true}
	}
	return nil
}

func remoteStatusError(status int, code string) *RemoteError {
	switch status {
	case http.StatusBadRequest:
		return &RemoteError{Code: firstCode(code, v1.ErrorInvalidRequest), Status: status}
	case http.StatusUnauthorized:
		return &RemoteError{Code: firstCode(code, v1.ErrorUnauthenticated), Status: status}
	case http.StatusForbidden:
		return &RemoteError{Code: firstCode(code, v1.ErrorBindingDenied), Status: status}
	case http.StatusServiceUnavailable:
		return &RemoteError{Code: firstCode(code, v1.ErrorProviderUnavailable), Status: status}
	case http.StatusBadGateway:
		return &RemoteError{Code: firstCode(code, v1.ErrorOutcomeUnknown), Status: status, Ambiguous: true}
	default:
		return &RemoteError{Code: firstCode(code, v1.ErrorOutcomeUnknown), Status: status, Ambiguous: status >= 500}
	}
}

func firstCode(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func mapAttachments(in []emailjobs.Attachment) []v1.Attachment {
	out := make([]v1.Attachment, len(in))
	for i, attachment := range in {
		out[i] = v1.Attachment{
			Filename:    attachment.Filename,
			ContentType: attachment.ContentType,
			Data:        append([]byte(nil), attachment.Data...),
		}
	}
	return out
}
