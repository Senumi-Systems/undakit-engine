// Package email hosts the optional SMTP delivery sidecar.
package email

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/mail"
	"os"
	"strconv"
	"strings"
	"time"

	emailcontract "github.com/senumi-systems/undakit-engine/contract/sidecar/email/v1"
	maildelivery "github.com/senumi-systems/undakit-engine/internal/email"
)

const defaultMaxRequestBytes int64 = 18 << 20
const maxConcurrentDeliveries = 2
const providerSendTimeout = 30 * time.Second

type Sender interface {
	SendContext(context.Context, *maildelivery.Message) error
}

type Config struct {
	Address         string
	TenantID        string
	ProviderID      string
	ServiceToken    string
	TLSCertFile     string
	TLSKeyFile      string
	MaxRequestBytes int64
}

type Server struct {
	config      Config
	sender      Sender
	tokenDigest [sha256.Size]byte
	httpServer  *http.Server
	inFlight    chan struct{}
}

func New(config Config, sender Sender) (*Server, error) {
	if strings.TrimSpace(config.Address) == "" {
		return nil, errors.New("email sidecar listen address is required")
	}
	if strings.TrimSpace(config.TenantID) == "" || strings.TrimSpace(config.ProviderID) == "" {
		return nil, errors.New("email sidecar tenant and provider binding are required")
	}
	if len(config.ServiceToken) < 32 {
		return nil, errors.New("email sidecar service token must contain at least 32 characters")
	}
	if strings.TrimSpace(config.TLSCertFile) == "" || strings.TrimSpace(config.TLSKeyFile) == "" {
		return nil, errors.New("email sidecar TLS certificate and key are required")
	}
	if sender == nil {
		return nil, errors.New("email sidecar sender is required")
	}
	if config.MaxRequestBytes <= 0 {
		config.MaxRequestBytes = defaultMaxRequestBytes
	}
	return &Server{
		config:      config,
		sender:      sender,
		tokenDigest: sha256.Sum256([]byte(config.ServiceToken)),
		inFlight:    make(chan struct{}, maxConcurrentDeliveries),
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("POST "+emailcontract.SendPath, s.send)
	return mux
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok\n")
}

func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	if s.sender == nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ready\n")
}

func (s *Server) send(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r.Header.Get("Authorization")) {
		writeError(w, http.StatusUnauthorized, emailcontract.ErrorUnauthenticated, "email sidecar authentication failed")
		return
	}
	select {
	case s.inFlight <- struct{}{}:
		defer func() { <-s.inFlight }()
	default:
		writeError(w, http.StatusServiceUnavailable, emailcontract.ErrorProviderUnavailable, "email sidecar is at its delivery limit")
		return
	}
	if r.ContentLength > s.config.MaxRequestBytes {
		writeError(w, http.StatusRequestEntityTooLarge, emailcontract.ErrorInvalidRequest, "request exceeds the configured limit")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request emailcontract.SendRequest
	if err := decoder.Decode(&request); err != nil {
		writeDecodeError(w, err)
		return
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, emailcontract.ErrorInvalidRequest, "request must contain one JSON object")
		return
	}
	if err := request.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, emailcontract.ErrorInvalidRequest, err.Error())
		return
	}
	if request.TenantID != s.config.TenantID || request.Provider != s.config.ProviderID {
		writeError(w, http.StatusForbidden, emailcontract.ErrorBindingDenied, "tenant or provider binding is not enabled")
		return
	}
	if _, err := mail.ParseAddress(request.To); err != nil {
		writeError(w, http.StatusBadRequest, emailcontract.ErrorInvalidRequest, "recipient address is invalid")
		return
	}
	attachments := make([]maildelivery.Attachment, 0, len(request.Attachments))
	for _, attachment := range request.Attachments {
		if _, _, err := mime.ParseMediaType(attachment.ContentType); err != nil {
			writeError(w, http.StatusBadRequest, emailcontract.ErrorInvalidRequest, "attachment content type is invalid")
			return
		}
		attachments = append(attachments, maildelivery.Attachment{
			Filename: attachment.Filename, ContentType: attachment.ContentType, Data: attachment.Data,
		})
	}
	message := &maildelivery.Message{
		To:          []string{request.To},
		Subject:     request.Subject,
		TextBody:    request.TextBody,
		Attachments: attachments,
	}
	sendCtx, cancel := context.WithTimeout(r.Context(), providerSendTimeout)
	defer cancel()
	if err := s.sender.SendContext(sendCtx, message); err != nil {
		// Once SendContext starts the provider operation, its failure can mean
		// the provider accepted the message but the reply was lost. Never tell
		// the caller this outcome is safe to retry.
		slog.Warn("email sidecar delivery outcome is unknown", "delivery_id", request.DeliveryID, "tenant_id", request.TenantID, "provider", request.Provider)
		writeError(w, http.StatusBadGateway, emailcontract.ErrorOutcomeUnknown, "provider delivery outcome is unknown")
		return
	}
	writeJSON(w, http.StatusOK, emailcontract.SendResponse{MessageID: request.DeliveryID, Accepted: true})
}

func (s *Server) authorized(header string) bool {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return false
	}
	provided := sha256.Sum256([]byte(strings.TrimSpace(strings.TrimPrefix(header, prefix))))
	return subtle.ConstantTimeCompare(s.tokenDigest[:], provided[:]) == 1
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		writeError(w, http.StatusRequestEntityTooLarge, emailcontract.ErrorInvalidRequest, "request exceeds the configured limit")
		return
	}
	writeError(w, http.StatusBadRequest, emailcontract.ErrorInvalidRequest, "request JSON is invalid")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, emailcontract.ErrorResponse{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// ListenAndServe requires TLS so the sidecar never accepts credentials or
// message content over a plaintext network connection.
func (s *Server) ListenAndServe(ctx context.Context) error {
	certificate, err := tls.LoadX509KeyPair(s.config.TLSCertFile, s.config.TLSKeyFile)
	if err != nil {
		return fmt.Errorf("load email sidecar TLS key pair: %w", err)
	}
	listener, err := net.Listen("tcp", s.config.Address)
	if err != nil {
		return fmt.Errorf("listen for email sidecar: %w", err)
	}
	s.httpServer = &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      45 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{certificate},
		},
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- s.httpServer.ServeTLS(listener, "", "")
	}()
	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
			_ = s.httpServer.Close()
			return fmt.Errorf("shut down email sidecar: %w", err)
		}
		err := <-serveErr
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func ConfigFromEnv() (Config, *maildelivery.Config, error) {
	read := func(name string) string { return strings.TrimSpace(os.Getenv(name)) }
	config := Config{
		Address:     read("UNDAKIT_EMAIL_SIDECAR_LISTEN_ADDR"),
		TenantID:    read("UNDAKIT_EMAIL_SIDECAR_TENANT_ID"),
		ProviderID:  read("UNDAKIT_EMAIL_SIDECAR_PROVIDER_ID"),
		TLSCertFile: read("UNDAKIT_EMAIL_SIDECAR_TLS_CERT"),
		TLSKeyFile:  read("UNDAKIT_EMAIL_SIDECAR_TLS_KEY"),
	}
	if config.Address == "" {
		config.Address = "127.0.0.1:9443"
	}
	tokenFile := read("UNDAKIT_EMAIL_SIDECAR_TOKEN_FILE")
	config.ServiceToken = read("UNDAKIT_EMAIL_SIDECAR_TOKEN")
	if tokenFile != "" {
		if config.ServiceToken != "" {
			return Config{}, nil, errors.New("set only one of UNDAKIT_EMAIL_SIDECAR_TOKEN_FILE and UNDAKIT_EMAIL_SIDECAR_TOKEN")
		}
		secret, err := os.ReadFile(tokenFile)
		if err != nil {
			return Config{}, nil, fmt.Errorf("read email sidecar service token file: %w", err)
		}
		config.ServiceToken = strings.TrimSpace(string(secret))
	}
	if raw := read("UNDAKIT_EMAIL_SIDECAR_MAX_REQUEST_BYTES"); raw != "" {
		limit, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || limit < 1024 {
			return Config{}, nil, errors.New("UNDAKIT_EMAIL_SIDECAR_MAX_REQUEST_BYTES must be an integer of at least 1024")
		}
		config.MaxRequestBytes = limit
	}
	smtpConfig := &maildelivery.Config{
		Host:     read("UNDAKIT_EMAIL_SIDECAR_SMTP_HOST"),
		Username: read("UNDAKIT_EMAIL_SIDECAR_SMTP_USERNAME"),
		Password: read("UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD"),
		From:     read("UNDAKIT_EMAIL_SIDECAR_SMTP_FROM"),
		TLSMode:  read("UNDAKIT_EMAIL_SIDECAR_SMTP_TLS_MODE"),
	}
	if passwordFile := read("UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD_FILE"); passwordFile != "" {
		if smtpConfig.Password != "" {
			return Config{}, nil, errors.New("set only one of UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD and UNDAKIT_EMAIL_SIDECAR_SMTP_PASSWORD_FILE")
		}
		secret, err := os.ReadFile(passwordFile)
		if err != nil {
			return Config{}, nil, fmt.Errorf("read email sidecar SMTP password file: %w", err)
		}
		smtpConfig.Password = strings.TrimSpace(string(secret))
	}
	if smtpConfig.Host == "" || smtpConfig.From == "" {
		return Config{}, nil, errors.New("email sidecar SMTP host and from address are required")
	}
	if rawPort := read("UNDAKIT_EMAIL_SIDECAR_SMTP_PORT"); rawPort != "" {
		port, err := strconv.Atoi(rawPort)
		if err != nil || port < 1 || port > 65535 {
			return Config{}, nil, errors.New("UNDAKIT_EMAIL_SIDECAR_SMTP_PORT must be between 1 and 65535")
		}
		smtpConfig.Port = port
	}
	return config, smtpConfig, nil
}
