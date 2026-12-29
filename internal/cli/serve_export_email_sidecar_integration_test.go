//go:build integration

package cli

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/senumi-systems/undakit-engine/contract"
	"github.com/senumi-systems/undakit-engine/internal/db"
	"github.com/senumi-systems/undakit-engine/internal/doctype"
	"github.com/senumi-systems/undakit-engine/internal/site"
	"golang.org/x/crypto/bcrypt"
)

const exportSidecarToken = "acceptance-export-sidecar-token-32-bytes-minimum"

// TestServeReportExportUsesConfiguredEmailSidecar verifies the assembled CLI
// Engine loads sidecar settings, authenticates an export request, persists the
// queued report, and delivers the original attachment through the remote port.
func TestServeReportExportUsesConfiguredEmailSidecar(t *testing.T) {
	if os.Getenv("UNDAKIT_ENGINE_EXPORT_EMAIL_SIDECAR") != "1" {
		t.Skip("set UNDAKIT_ENGINE_EXPORT_EMAIL_SIDECAR=1 to run disposable MySQL Engine sidecar acceptance")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is required for the disposable MySQL container")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	container := "undakit-export-email-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	startDB := exec.CommandContext(ctx, "docker", "run", "--rm", "-d", "--name", container,
		"--tmpfs", "/var/lib/mysql:rw,size=768m", "-e", "MYSQL_ROOT_PASSWORD=acceptance-only",
		"-e", "MYSQL_DATABASE=undakit_platform", "-p", "127.0.0.1::3306", "mysql:8.4.11")
	if output, err := startDB.CombinedOutput(); err != nil {
		t.Fatalf("start disposable export-email MySQL: %v (%s)", err, strings.TrimSpace(string(output)))
	}
	defer func() { _ = exec.Command("docker", "rm", "-f", container).Run() }()
	platformPort := inspectDockerPort(ctx, t, container, "3306/tcp")
	waitMySQLContainer(ctx, t, container)
	address := netJoinLoopback(platformPort)
	dsn := fmt.Sprintf("root:acceptance-only@tcp(%s)/undakit_platform?parseTime=true&multiStatements=true", address)
	platform, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("open disposable platform database:", err)
	}
	defer platform.Close()
	for {
		if err := platform.PingContext(ctx); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("disposable platform database did not accept host connections:", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	dialect := db.Resolve("mysql")
	if err := site.BootstrapPlatformRegistry(ctx, platform, dialect); err != nil {
		t.Fatal("bootstrap disposable platform registry:", err)
	}
	suffix := contract.NewID()[:12]
	tenantDB := "undakit_export_email_" + suffix
	if _, err := platform.ExecContext(ctx, "CREATE DATABASE `"+tenantDB+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"); err != nil {
		t.Fatal("create disposable tenant database:", err)
	}
	defer func() {
		if _, err := platform.Exec("DROP DATABASE `" + tenantDB + "`"); err != nil {
			t.Errorf("drop disposable tenant database: %v", err)
		}
	}()
	hostname := "export-" + suffix + ".example.invalid"
	registry := site.NewSQLSiteRegistry(platform, "mysql")
	if err := registry.Upsert(&site.Config{
		Hostname: hostname, DomainsList: []string{hostname}, DBType: "mysql", DBHost: "127.0.0.1",
		DBPort: mustPort(t, platformPort), DBName: tenantDB, DBUser: "root", DBPassword: "acceptance-only",
	}); err != nil {
		t.Fatal("register disposable tenant:", err)
	}
	entry, err := registry.ResolveAlias(hostname)
	if err != nil {
		t.Fatal("resolve disposable tenant:", err)
	}
	tenant, err := contract.ParseTenantID(entry.SiteID)
	if err != nil {
		t.Fatal("parse canonical tenant ID:", err)
	}
	tenantDBConn, err := sql.Open("mysql", fmt.Sprintf("root:acceptance-only@tcp(%s)/%s?parseTime=true&multiStatements=true", address, tenantDB))
	if err != nil {
		t.Fatal("open disposable tenant database:", err)
	}
	tenantDBConn.SetMaxOpenConns(4)
	defer tenantDBConn.Close()
	if err := site.BootstrapSystemTables(ctx, tenantDBConn, dialect); err != nil {
		t.Fatal("bootstrap disposable tenant tables:", err)
	}
	if err := site.ImportConfigFromSnapshot(tenantDBConn, doctype.NewRegistry(), tenantDB, hostname, "export sidecar acceptance", &doctype.ConfigSnapshot{
		Roles: []*doctype.Role{{Name: doctype.AdminRole}},
	}, dialect, nil); err != nil {
		t.Fatal("import disposable administrator role:", err)
	}
	password := "Acceptance-only-73!"
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal("hash acceptance user password:", err)
	}
	userName, userEmail := "exporter-"+suffix, "exporter-"+suffix+"@example.invalid"
	if _, err := tenantDBConn.ExecContext(ctx, `INSERT INTO _undakit_user (name,site,email,password_hash,full_name,enabled,email_verified_at,roles) VALUES (?,?,?,?,?,1,CURRENT_TIMESTAMP(6),?)`,
		userName, hostname, userEmail, string(hash), userName, doctype.AdminRole); err != nil {
		t.Fatal("insert acceptance user:", err)
	}

	mailbox := startAcceptanceSMTP(t)
	tokenPath := filepath.Join(t.TempDir(), "sidecar-token")
	if err := os.WriteFile(tokenPath, []byte(exportSidecarToken), 0600); err != nil {
		t.Fatal("write sidecar service token:", err)
	}

	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve Engine source directory")
	}
	root := filepath.Dir(filepath.Dir(filepath.Dir(sourceFile)))
	binary := filepath.Join(t.TempDir(), "undakit-export-email-acceptance")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/undakit")
	build.Dir, build.Stdout, build.Stderr = root, os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		t.Fatal("build Engine for sidecar acceptance:", err)
	}
	sidecarBinary := filepath.Join(t.TempDir(), "undakit-email-sidecar-acceptance")
	build = exec.CommandContext(ctx, "go", "build", "-o", sidecarBinary, "./cmd/undakit-email-sidecar")
	build.Dir, build.Stdout, build.Stderr = root, os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		t.Fatal("build email sidecar for acceptance:", err)
	}
	caPath, certPath, keyPath := acceptanceSidecarTLSFiles(t)
	sidecarPort := freeTCPPort(t)
	sidecarEnv := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "TMPDIR=" + os.TempDir(),
		"UNDAKIT_EMAIL_SIDECAR_LISTEN_ADDR=127.0.0.1:" + strconv.Itoa(sidecarPort),
		"UNDAKIT_EMAIL_SIDECAR_TENANT_ID=" + string(tenant),
		"UNDAKIT_EMAIL_SIDECAR_PROVIDER_ID=acceptance-smtp",
		"UNDAKIT_EMAIL_SIDECAR_TOKEN_FILE=" + tokenPath,
		"UNDAKIT_EMAIL_SIDECAR_TLS_CERT=" + certPath,
		"UNDAKIT_EMAIL_SIDECAR_TLS_KEY=" + keyPath,
		"UNDAKIT_EMAIL_SIDECAR_SMTP_HOST=127.0.0.1",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_PORT=" + strconv.Itoa(mailbox.port),
		"UNDAKIT_EMAIL_SIDECAR_SMTP_FROM=exports@undakit.local",
		"UNDAKIT_EMAIL_SIDECAR_SMTP_TLS_MODE=plain",
	}
	startSidecar := func() *exec.Cmd {
		cmd := exec.CommandContext(ctx, sidecarBinary)
		cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, sidecarEnv, os.Stderr, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal("start email sidecar process:", err)
		}
		waitAcceptanceSidecarReady(t, ctx, sidecarPort, caPath, cmd)
		return cmd
	}
	stopSidecar := func(cmd *exec.Cmd) {
		if cmd == nil || cmd.Process == nil {
			return
		}
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}
	sidecarProcess := startSidecar()
	defer stopSidecar(sidecarProcess)
	port := freeTCPPort(t)
	env := isolatedWorkflowRestartEnvironment(dsn, platformPort, t.TempDir(), "engine:export-email:"+suffix)
	env = append(env,
		"UNDAKIT_EXPORT_EMAIL_SIDECAR_URL=https://127.0.0.1:"+strconv.Itoa(sidecarPort),
		"UNDAKIT_EXPORT_EMAIL_SIDECAR_TENANT_ID="+string(tenant),
		"UNDAKIT_EXPORT_EMAIL_SIDECAR_PROVIDER_ID=acceptance-smtp",
		"UNDAKIT_EXPORT_EMAIL_SIDECAR_TOKEN_FILE="+tokenPath,
		"UNDAKIT_EXPORT_EMAIL_SIDECAR_CA_FILE="+caPath,
		"UNDAKIT_SMTP_HOST=127.0.0.1",
		"UNDAKIT_SMTP_PORT="+strconv.Itoa(mailbox.port),
		"UNDAKIT_SMTP_FROM=exports@undakit.local",
		"UNDAKIT_SMTP_TLS_MODE=plain",
	)
	client := newWorkflowRestartHTTPClient(t)
	process := startCellAcceptanceEngine(t, ctx, root, binary, port, env)
	defer process.stop(t)
	process.waitPing(t, ctx, client)
	if status, body := sitePathPingDetails(client, port, entry.SiteID); status != http.StatusOK {
		t.Fatalf("tenant activation = HTTP %d, want 200; body=%s; logs=%s", status, body, tailAcceptanceLog(redactedCellEngineLogs(process), 8192))
	}
	prefix := fmt.Sprintf("http://127.0.0.1:%d/s/%s", port, entry.SiteID)
	csrf, err := client.Get(prefix + "/api/auth/providers")
	if err != nil {
		t.Fatal("request tenant CSRF cookie:", err)
	}
	_ = csrf.Body.Close()
	if csrf.StatusCode != http.StatusOK {
		t.Fatalf("request tenant CSRF cookie: HTTP %d", csrf.StatusCode)
	}
	loginStatus, loginBody, err := postWorkflowRestartJSON(ctx, client, prefix+"/api/auth/login", "", map[string]string{
		"email": userEmail, "password": password,
	}, nil)
	if err != nil || loginStatus != http.StatusOK {
		t.Fatalf("authenticate export user: status=%d error=%v body=%s; logs=%s", loginStatus, err, loginBody, tailAcceptanceLog(redactedCellEngineLogs(process), 8192))
	}
	const csv = "name,count\nexample,42\n"
	target := prefix + "/api/v1/reports/export"
	var queued exportAcceptanceResponse
	input := map[string]string{
		"title": "CLI acceptance", "period": "last month", "recipient": "reports@example.invalid", "csv": csv,
	}
	status, body, err := postWorkflowRestartJSON(ctx, client, target, "", input, &queued)
	if err != nil || status != http.StatusAccepted || queued.Data.ID == "" || queued.Data.Status != "queued" {
		t.Fatalf("queue report export: status=%d error=%v body=%s logs=%s", status, err, body, tailAcceptanceLog(redactedCellEngineLogs(process), 8192))
	}
	assertAcceptanceSMTPMessage(t, ctx, mailbox.received, "reports@example.invalid", "Report: CLI acceptance", "cli-acceptance-export.csv", csv)
	waitExportAcceptanceStatus(t, client, target+"/"+queued.Data.ID, "sent")

	stopSidecar(sidecarProcess)
	sidecarProcess = startSidecar()
	queued = exportAcceptanceResponse{}
	status, body, err = postWorkflowRestartJSON(ctx, client, target, "", input, &queued)
	if err != nil || status != http.StatusAccepted || queued.Data.ID == "" {
		t.Fatalf("queue export after sidecar restart: status=%d error=%v body=%s", status, err, body)
	}
	assertAcceptanceSMTPMessage(t, ctx, mailbox.received, "reports@example.invalid", "Report: CLI acceptance", "cli-acceptance-export.csv", csv)
	waitExportAcceptanceStatus(t, client, target+"/"+queued.Data.ID, "sent")
	stopSidecar(sidecarProcess)
	sidecarProcess = nil
	queued = exportAcceptanceResponse{}
	status, body, err = postWorkflowRestartJSON(ctx, client, target, "", input, &queued)
	if err != nil || status != http.StatusAccepted || queued.Data.ID == "" {
		t.Fatalf("queue export during sidecar outage: status=%d error=%v body=%s", status, err, body)
	}
	waitExportAcceptanceStatus(t, client, target+"/"+queued.Data.ID, "outcome_unknown")
	if status, body := sitePathPingDetails(client, port, entry.SiteID); status != http.StatusOK {
		t.Fatalf("tenant ping during sidecar outage = HTTP %d, want 200; body=%s", status, body)
	}
	stopSidecar(sidecarProcess)
	process.stop(t)
}

type exportAcceptanceResponse struct {
	Data struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"data"`
}

type acceptanceMailbox struct {
	port     int
	mu       sync.Mutex
	messages []string
	received chan string
}

func (m *acceptanceMailbox) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.messages)
}

func startAcceptanceSMTP(t *testing.T) *acceptanceMailbox {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("listen for acceptance SMTP:", err)
	}
	m := &acceptanceMailbox{port: listener.Addr().(*net.TCPAddr).Port, received: make(chan string, 16)}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				reader := bufio.NewReader(conn)
				_, _ = io.WriteString(conn, "220 localhost ESMTP\r\n")
				var data strings.Builder
				inData := false
				for {
					line, readErr := reader.ReadString('\n')
					if readErr != nil {
						return
					}
					command := strings.TrimRight(line, "\r\n")
					switch {
					case strings.HasPrefix(command, "EHLO ") || strings.HasPrefix(command, "HELO "):
						_, _ = io.WriteString(conn, "250-localhost\r\n250 OK\r\n")
					case strings.HasPrefix(command, "MAIL FROM:") || strings.HasPrefix(command, "RCPT TO:"):
						_, _ = io.WriteString(conn, "250 OK\r\n")
					case command == "DATA":
						inData = true
						_, _ = io.WriteString(conn, "354 send content\r\n")
					case inData && command == ".":
						m.mu.Lock()
						m.messages = append(m.messages, data.String())
						m.mu.Unlock()
						select {
						case m.received <- data.String():
						default:
						}
						_, _ = io.WriteString(conn, "250 queued\r\n")
						inData = false
					case command == "QUIT":
						_, _ = io.WriteString(conn, "221 bye\r\n")
						return
					default:
						if inData {
							data.WriteString(line)
						}
						_, _ = io.WriteString(conn, "250 OK\r\n")
					}
				}
			}(conn)
		}
	}()
	return m
}

func assertAcceptanceSMTPMessage(t *testing.T, ctx context.Context, messages <-chan string, recipient, subject, filename, attachment string) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case message := <-messages:
			encodedAttachment := base64.StdEncoding.EncodeToString([]byte(attachment))
			if strings.Contains(message, recipient) && strings.Contains(message, subject) && strings.Contains(message, filename) && strings.Contains(message, encodedAttachment) {
				return
			}
			t.Fatalf("SMTP message did not match expected recipient, subject, filename and attachment: %q", message)
		case <-ctx.Done():
			t.Fatal("waiting for SMTP message:", ctx.Err())
		case <-timeout.C:
			t.Fatalf("expected SMTP message for %q with attachment %q", recipient, filename)
		}
	}
}

func acceptanceSidecarTLSFiles(t *testing.T) (caPath, certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "127.0.0.1"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	certPath, keyPath, caPath = filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key"), filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(certPath, cert, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, cert, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0600); err != nil {
		t.Fatal(err)
	}
	return
}

func waitAcceptanceSidecarReady(t *testing.T, ctx context.Context, port int, caPath string, cmd *exec.Cmd) {
	t.Helper()
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("load acceptance sidecar CA")
	}
	client := &http.Client{Timeout: 300 * time.Millisecond, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}
	defer client.CloseIdleConnections()
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		request, _ := http.NewRequestWithContext(deadline, http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d/readyz", port), nil)
		response, reqErr := client.Do(request)
		if reqErr == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		if cmd.ProcessState != nil {
			t.Fatalf("email sidecar exited before ready: %v", cmd.ProcessState)
		}
		select {
		case <-deadline.Done():
			t.Fatalf("email sidecar did not become ready: %v", deadline.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func waitExportAcceptanceStatus(t *testing.T, client *http.Client, target, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("read export status waiting for %s: %v", want, err)
		}
		var result exportAcceptanceResponse
		err = json.NewDecoder(resp.Body).Decode(&result)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("read export status: HTTP %d, error=%v", resp.StatusCode, err)
		}
		if result.Data.Status == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("export status = %s, want %s", result.Data.Status, want)
		case <-ticker.C:
		}
	}
}
