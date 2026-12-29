// Package v1 defines the private email delivery contract between Engine and
// the optional email sidecar.
package v1

import (
	"errors"
	"strings"
	"unicode/utf8"
)

const (
	SendPath                 = "/v1/send"
	MaxAttachmentBytes int64 = 12 << 20

	ErrorInvalidRequest      = "invalid_request"
	ErrorUnauthenticated     = "unauthenticated"
	ErrorBindingDenied       = "binding_denied"
	ErrorProviderUnavailable = "provider_unavailable"
	ErrorOutcomeUnknown      = "outcome_unknown"
	ErrorInternal            = "internal_error"
)

// SendRequest contains only the delivery data needed by the configured
// sidecar. Attachment.Data is encoded as base64 by JSON.
type SendRequest struct {
	DeliveryID  string       `json:"delivery_id"`
	TenantID    string       `json:"tenant_id"`
	Provider    string       `json:"provider"`
	To          string       `json:"to"`
	Subject     string       `json:"subject"`
	TextBody    string       `json:"text_body"`
	Attachments []Attachment `json:"attachments,omitempty"`
}

type Attachment struct {
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Data        []byte `json:"data"`
}

type SendResponse struct {
	MessageID string `json:"message_id"`
	Accepted  bool   `json:"accepted"`
}

type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (r SendRequest) Validate() error {
	if strings.TrimSpace(r.DeliveryID) == "" || len(r.DeliveryID) > 256 || strings.ContainsAny(r.DeliveryID, "\r\n\x00") {
		return errors.New("delivery_id is invalid")
	}
	if strings.TrimSpace(r.TenantID) == "" || len(r.TenantID) > 160 || strings.ContainsAny(r.TenantID, "\r\n\x00") {
		return errors.New("tenant_id is invalid")
	}
	if strings.TrimSpace(r.Provider) == "" || len(r.Provider) > 80 || strings.ContainsAny(r.Provider, "\r\n\x00") {
		return errors.New("provider is invalid")
	}
	if strings.TrimSpace(r.To) == "" || len(r.To) > 320 || strings.ContainsAny(r.To, "\r\n\x00") {
		return errors.New("to is invalid")
	}
	if !utf8.ValidString(r.Subject) || len(r.Subject) > 998 || strings.ContainsAny(r.Subject, "\r\n\x00") {
		return errors.New("subject is invalid")
	}
	if !utf8.ValidString(r.TextBody) {
		return errors.New("text_body must be valid UTF-8")
	}
	var attachmentBytes int64
	for _, a := range r.Attachments {
		if strings.TrimSpace(a.Filename) == "" || strings.TrimSpace(a.ContentType) == "" {
			return errors.New("attachment metadata and data are required")
		}
		if len(a.Filename) > 180 || strings.ContainsAny(a.Filename, "\\/\r\n\x00") {
			return errors.New("attachment filename is invalid")
		}
		if len(a.ContentType) > 200 || strings.ContainsAny(a.ContentType, "\r\n\x00") {
			return errors.New("attachment content type is invalid")
		}
		attachmentBytes += int64(len(a.Data))
		if attachmentBytes > MaxAttachmentBytes {
			return errors.New("attachment data exceeds the delivery limit")
		}
	}
	return nil
}
