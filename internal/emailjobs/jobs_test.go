package emailjobs

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/senumi-systems/undakit-engine/internal/db"
	"github.com/senumi-systems/undakit-engine/internal/email"
)

type deliveryFunc func(context.Context, DeliveryRequest) error

func (f deliveryFunc) Send(ctx context.Context, req DeliveryRequest) error {
	return f(ctx, req)
}

type smtpDelivery struct{ sender *email.Sender }

func (d smtpDelivery) Send(ctx context.Context, req DeliveryRequest) error {
	attachments := make([]email.Attachment, len(req.Attachments))
	for i, attachment := range req.Attachments {
		attachments[i] = email.Attachment{
			Filename: attachment.Filename, ContentType: attachment.ContentType,
			Data: attachment.Data,
		}
	}
	return d.sender.SendContext(ctx, &email.Message{
		To: []string{req.To}, Subject: req.Subject, TextBody: req.TextBody,
		Attachments: attachments,
	})
}

func testStore(t *testing.T) (*sql.DB, *Store) {
	t.Helper()
	database, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = database.Close() })
	store, err := NewStore(database, db.Resolve("libsql"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	return database, store
}

func TestEnqueueAndReadJobIsTenantAndActorScoped(t *testing.T) {
	_, store := testStore(t)
	job := Job{ID: "01KORATESTEXPORT000000000001", Site: "site-a", Actor: "user-a", Recipient: "a@example.test", Subject: "Export", Body: "Attached", Filename: "rows.csv", ContentType: "text/csv", Data: []byte("a\nb\n")}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatal("enqueue:", err)
	}
	got, err := store.Get(context.Background(), "site-a", "user-a", job.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if got.Status != "queued" || got.Recipient != job.Recipient {
		t.Fatalf("unexpected job: %+v", got)
	}
	if _, err := store.Get(context.Background(), "site-b", "user-a", job.ID); err != ErrNotFound {
		t.Fatalf("cross-tenant get error = %v", err)
	}
	if _, err := store.Get(context.Background(), "site-a", "user-b", job.ID); err != ErrNotFound {
		t.Fatalf("cross-actor get error = %v", err)
	}
}

func TestWorkerMarksStaleDeliveryUnknownWithoutReplayingIt(t *testing.T) {
	database, store := testStore(t)
	stale := time.Now().UTC().Add(-3 * time.Minute).Format(time.RFC3339Nano)
	_, err := database.Exec(`INSERT INTO _undakit_email_job (id, site, actor, recipient, subject, body, filename, content_type, data, status, error_code, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, "01KORATESTEXPORT000000000002", "site-a", "user-a", "a@example.test", "Export", "Attached", "rows.csv", "text/csv", []byte("a\n"), "sending", "", stale, stale)
	if err != nil {
		t.Fatal(err)
	}
	worker := &Worker{Store: store, Site: "site-a", Delivery: deliveryFunc(func(context.Context, DeliveryRequest) error { return nil })}
	if processed, err := worker.processOne(context.Background()); err != nil || processed {
		t.Fatalf("processOne = %t, %v", processed, err)
	}
	got, err := store.Get(context.Background(), "site-a", "user-a", "01KORATESTEXPORT000000000002")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "outcome_unknown" || got.ErrorCode != "email.delivery_outcome_unknown" {
		t.Fatalf("recovered job = %+v", got)
	}
}

func TestWorkerSendsQueuedJobAndMarksItSent(t *testing.T) {
	_, store := testStore(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = fmt.Fprint(conn, "220 localhost ESMTP\r\n")
		reader := bufio.NewReader(conn)
		for {
			command, readErr := reader.ReadString('\n')
			if readErr != nil {
				break
			}
			switch {
			case len(command) >= 4 && command[:4] == "EHLO":
				_, _ = fmt.Fprint(conn, "250-localhost\r\n250 OK\r\n")
			case len(command) >= 4 && command[:4] == "HELO":
				_, _ = fmt.Fprint(conn, "250 OK\r\n")
			case len(command) >= 10 && command[:10] == "MAIL FROM:":
				_, _ = fmt.Fprint(conn, "250 OK\r\n")
			case len(command) >= 8 && command[:8] == "RCPT TO:":
				_, _ = fmt.Fprint(conn, "250 OK\r\n")
			case len(command) >= 4 && command[:4] == "DATA":
				_, _ = fmt.Fprint(conn, "354 send\r\n")
				for {
					line, _ := reader.ReadString('\n')
					if line == ".\r\n" {
						break
					}
				}
				_, _ = fmt.Fprint(conn, "250 accepted\r\n")
			case len(command) >= 4 && command[:4] == "QUIT":
				_, _ = fmt.Fprint(conn, "221 bye\r\n")
				return
			default:
				_, _ = fmt.Fprint(conn, "250 OK\r\n")
			}
		}
	}()
	job := Job{ID: "01KORATESTEXPORT000000000003", Site: "site-a", Actor: "user-a", Recipient: "a@example.test", Subject: "Export", Body: "Attached", Filename: "rows.csv", ContentType: "text/csv", Data: []byte("a\nb\n")}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatal("enqueue:", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	worker := &Worker{Store: store, Site: "site-a", Delivery: smtpDelivery{sender: email.NewSender(&email.Config{Host: "127.0.0.1", Port: port, TLSMode: "plain"})}}
	processed, err := worker.processOne(context.Background())
	if err != nil || !processed {
		t.Fatalf("processOne = %t, %v", processed, err)
	}
	got, err := store.Get(context.Background(), "site-a", "user-a", job.ID)
	if err != nil || got.Status != "sent" {
		t.Fatalf("job = %+v, err = %v", got, err)
	}
}

func TestWorkerDeliversTenantScopedStableRequestAndMarksAmbiguousOutcomeUnknown(t *testing.T) {
	_, store := testStore(t)
	job := Job{
		ID: "01KORATESTEXPORT000000000004", Site: "site-a", Actor: "user-a",
		Recipient: "a@example.test", Subject: "Export", Body: "Attached",
		Filename: "rows.csv", ContentType: "text/csv", Data: []byte("a\nb\n"),
	}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatal("enqueue:", err)
	}
	var got DeliveryRequest
	worker := &Worker{Store: store, Site: job.Site, TenantID: "tenant-canonical-7", Delivery: deliveryFunc(func(_ context.Context, req DeliveryRequest) error {
		got = req
		return errors.New("connection lost after provider acceptance")
	})}
	processed, err := worker.processOne(context.Background())
	if err != nil || !processed {
		t.Fatalf("processOne = %t, %v", processed, err)
	}
	if got.DeliveryID != "tenant-canonical-7/"+job.ID || got.TenantID != "tenant-canonical-7" {
		t.Fatalf("delivery identity = %q tenant = %q", got.DeliveryID, got.TenantID)
	}
	if got.To != job.Recipient || got.Subject != job.Subject || got.TextBody != job.Body {
		t.Fatalf("delivery fields = %+v", got)
	}
	if len(got.Attachments) != 1 || got.Attachments[0].Filename != job.Filename || got.Attachments[0].ContentType != job.ContentType || string(got.Attachments[0].Data) != string(job.Data) {
		t.Fatalf("delivery attachment = %+v", got.Attachments)
	}
	stored, err := store.Get(context.Background(), job.Site, job.Actor, job.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if stored.Status != "outcome_unknown" || stored.ErrorCode != "email.delivery_outcome_unknown" {
		t.Fatalf("ambiguous delivery state = %+v", stored)
	}
}

func TestConcurrentWorkersClaimOneDelivery(t *testing.T) {
	_, store := testStore(t)
	job := Job{
		ID: "01KORATESTEXPORT000000000005", Site: "site-a", Actor: "user-a",
		Recipient: "a@example.test", Subject: "Export", Body: "Attached",
		Filename: "rows.csv", ContentType: "text/csv", Data: []byte("a\nb\n"),
	}
	if err := store.Enqueue(context.Background(), job); err != nil {
		t.Fatal("enqueue:", err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var sends atomic.Int32
	delivery := deliveryFunc(func(context.Context, DeliveryRequest) error {
		sends.Add(1)
		close(started)
		<-release
		return nil
	})
	first := &Worker{Store: store, Site: job.Site, Delivery: delivery}
	second := &Worker{Store: store, Site: job.Site, Delivery: delivery}
	firstResult := make(chan error, 1)
	go func() {
		processed, err := first.processOne(context.Background())
		if err == nil && !processed {
			err = errors.New("first worker did not claim a queued job")
		}
		firstResult <- err
	}()
	<-started
	if processed, err := second.processOne(context.Background()); err != nil || processed {
		close(release)
		t.Fatalf("second worker processOne = %t, %v", processed, err)
	}
	close(release)
	if err := <-firstResult; err != nil {
		t.Fatal("first worker:", err)
	}
	if got := sends.Load(); got != 1 {
		t.Fatalf("delivery sends = %d, want 1", got)
	}
	stored, err := store.Get(context.Background(), job.Site, job.Actor, job.ID)
	if err != nil {
		t.Fatal("get:", err)
	}
	if stored.Status != "sent" {
		t.Fatalf("job status = %q, want sent", stored.Status)
	}
}
