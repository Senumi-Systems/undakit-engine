package engine

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/senumi-systems/undakit-engine/contract"
)

type sidecarEndpointConfig struct {
	Endpoint  string
	TenantID  string
	TokenFile string
	CAFile    string
}

func (cfg sidecarEndpointConfig) connect() (*http.Client, string, error) {
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" {
		return nil, "", errors.New("an HTTPS sidecar URL is required")
	}
	if _, err := contract.ParseTenantID(cfg.TenantID); err != nil || cfg.TokenFile == "" {
		return nil, "", errors.New("sidecar tenant ID and token file are required")
	}
	raw, err := os.ReadFile(cfg.TokenFile)
	token := strings.TrimSpace(string(raw))
	if err != nil || len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return nil, "", errors.New("sidecar token file must contain a credential of at least 32 bytes on one line")
	}
	client, err := cfg.httpClient()
	return client, token, err
}

func (cfg sidecarEndpointConfig) httpClient() (*http.Client, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CAFile != "" {
		certs, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, errors.New("cannot read sidecar CA file")
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(certs) {
			return nil, errors.New("sidecar CA file contains no certificates")
		}
		tlsConfig.RootCAs = roots
	}
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true,
		DialContext:     (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		IdleConnTimeout: 30 * time.Second, MaxIdleConnsPerHost: 2, MaxConnsPerHost: 4,
	}}, nil
}
