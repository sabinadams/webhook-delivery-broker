package fanout_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"webhook-delivery-broker/internal/fanout"
	"webhook-delivery-broker/internal/migrate"
)

func TestAcceptRegistersSubscribedWebhooks(t *testing.T) {
	db := openDatabase(t)
	mustExec(t, db, `INSERT INTO users (email) VALUES ('ada@example.com')`)
	mustExec(t, db, `INSERT INTO webhooks (user_id, url, secret) VALUES (1, 'https://example.com/a', 'alpha'), (1, 'https://example.com/b', 'beta')`)
	mustExec(t, db, `INSERT INTO webhook_events (webhook_id, event) VALUES (1, 'user.updated'), (2, 'user.updated'), (2, 'user.created')`)

	payload := []byte(`{"type":"user.updated","data":{"id":1,"email":"ada@example.com","created_at":"2026-12-04 00:00:00"}}`)
	if err := fanout.Accept(context.Background(), db, 1, payload); err != nil {
		t.Fatal(err)
	}
	if err := fanout.Accept(context.Background(), db, 1, payload); err != nil {
		t.Fatal(err)
	}

	var deliveries int
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE outbox_id = 1 AND status = 'pending'`).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if deliveries != 2 {
		t.Fatalf("deliveries = %d", deliveries)
	}
}

func TestAcceptUsesDeleteSnapshotAndSkipsOtherEvents(t *testing.T) {
	db := openDatabase(t)
	mustExec(t, db, `INSERT INTO users (email) VALUES ('ada@example.com')`)
	mustExec(t, db, `INSERT INTO webhooks (user_id, url, secret) VALUES (1, 'https://example.com/a', 'alpha'), (1, 'https://example.com/updated-only', 'delta')`)
	mustExec(t, db, `INSERT INTO webhook_events (webhook_id, event) VALUES (1, 'user.created'), (2, 'user.updated')`)

	if err := fanout.Accept(context.Background(), db, 1, []byte(`{"type":"user.created","data":{"id":1,"email":"ada@example.com","created_at":"2026-12-04 00:00:00"}}`)); err != nil {
		t.Fatal(err)
	}
	if err := fanout.Accept(context.Background(), db, 2, []byte(`{"type":"user.deleted","data":{"id":2,"email":"grace@example.com","created_at":"2026-12-04 00:00:00"},"webhooks":[{"id":9,"user_id":2,"url":"https://example.com/gone","secret":"gamma"}]}`)); err != nil {
		t.Fatal(err)
	}
	if err := fanout.Accept(context.Background(), db, 3, []byte(`{"type":"user.updated","data":{"id":1,"email":"ada@example.com","created_at":"2026-12-04 00:00:00"}}`)); err != nil {
		t.Fatal(err)
	}

	var created, deleted, updated string
	if err := db.QueryRow(`SELECT url FROM deliveries WHERE subject = 'user.created'`).Scan(&created); err != nil {
		t.Fatal(err)
	}
	if created != "https://example.com/a" {
		t.Fatalf("created url = %s", created)
	}
	if err := db.QueryRow(`SELECT url FROM deliveries WHERE subject = 'user.deleted'`).Scan(&deleted); err != nil {
		t.Fatal(err)
	}
	if deleted != "https://example.com/gone" {
		t.Fatalf("deleted url = %s", deleted)
	}
	if err := db.QueryRow(`SELECT url FROM deliveries WHERE subject = 'user.updated'`).Scan(&updated); err != nil {
		t.Fatal(err)
	}
	if updated != "https://example.com/updated-only" {
		t.Fatalf("updated url = %s", updated)
	}
}

func TestAcceptRejectsBadPayload(t *testing.T) {
	db := openDatabase(t)
	err := fanout.Accept(context.Background(), db, 1, []byte(`{`))
	if !errors.Is(err, fanout.ErrPermanent) {
		t.Fatalf("err = %v", err)
	}
}

func openDatabase(t *testing.T) *sql.DB {
	t.Helper()
	db, err := migrate.Open(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustExec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatal(err)
	}
}
