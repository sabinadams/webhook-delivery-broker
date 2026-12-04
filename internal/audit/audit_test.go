package audit_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"webhook-delivery-broker/internal/audit"
	"webhook-delivery-broker/internal/migrate"
)

func TestRecordIsIdempotent(t *testing.T) {
	db := openDatabase(t)
	payload := []byte(`{"type":"user.created","data":{"id":1}}`)
	if err := audit.Record(context.Background(), db, 4, payload); err != nil {
		t.Fatal(err)
	}
	if err := audit.Record(context.Background(), db, 4, payload); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM audit_log WHERE outbox_id = 4 AND subject = 'user.created'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("rows = %d", n)
	}
}

func TestRecordRejectsBadPayload(t *testing.T) {
	db := openDatabase(t)
	err := audit.Record(context.Background(), db, 1, []byte(`nope`))
	if !errors.Is(err, audit.ErrPermanent) {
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
