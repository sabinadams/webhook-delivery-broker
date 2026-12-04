package publish_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"webhook-delivery-broker/internal/migrate"
	"webhook-delivery-broker/internal/publish"
)

type fakeBus struct {
	ids  []string
	fail string
}

func (f *fakeBus) Publish(_ context.Context, _ []byte, msgID string) error {
	if msgID == f.fail {
		return errors.New("broker down")
	}
	f.ids = append(f.ids, msgID)
	return nil
}

func TestPollMarksOnlyAckedRows(t *testing.T) {
	db := openDatabase(t)
	mustExec(t, db, `INSERT INTO event_outbox (subject, payload) VALUES ('user.created', '{"type":"user.created"}'), ('user.updated', '{"type":"user.updated"}')`)
	bus := &fakeBus{fail: "2"}

	n, err := publish.Poll(context.Background(), db, bus, 10)
	if err == nil {
		t.Fatal("expected publish error")
	}
	if n != 1 {
		t.Fatalf("published = %d", n)
	}
	if len(bus.ids) != 1 || bus.ids[0] != "1" {
		t.Fatalf("ids = %v", bus.ids)
	}

	var published int
	if err := db.QueryRow(`SELECT COUNT(*) FROM event_outbox WHERE published_at IS NOT NULL`).Scan(&published); err != nil {
		t.Fatal(err)
	}
	if published != 1 {
		t.Fatalf("published rows = %d", published)
	}

	bus.fail = ""
	n, err = publish.Poll(context.Background(), db, bus, 10)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("second poll = %d", n)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL`).Scan(&published); err != nil {
		t.Fatal(err)
	}
	if published != 0 {
		t.Fatalf("unpublished = %d", published)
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
