package publish

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
)

// Bus accepts one outbox payload. msgID is the outbox id.
type Bus interface {
	Publish(ctx context.Context, payload []byte, msgID string) error
}

// Poll publishes one chunk of unpublished outbox rows, oldest first.
// published_at is set on a row only after that row's publish call returns.
// A later failure leaves the remaining rows unpublished.
func Poll(ctx context.Context, db *sql.DB, bus Bus, chunk int) (int, error) {
	if chunk < 1 {
		return 0, fmt.Errorf("chunk size must be positive")
	}
	events, err := unpublished(ctx, db, chunk)
	if err != nil || len(events) == 0 {
		return 0, err
	}
	var n int
	for _, event := range events {
		if err := bus.Publish(ctx, []byte(event.payload), strconv.FormatInt(event.id, 10)); err != nil {
			return n, err
		}
		if err := markPublished(ctx, db, event.id); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

type outboxRow struct {
	id      int64
	payload string
}

func unpublished(ctx context.Context, db *sql.DB, chunk int) ([]outboxRow, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, payload
		FROM event_outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT ?
	`, chunk)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []outboxRow
	for rows.Next() {
		var event outboxRow
		if err := rows.Scan(&event.id, &event.payload); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func markPublished(ctx context.Context, db *sql.DB, id int64) error {
	_, err := db.ExecContext(ctx, `
		UPDATE event_outbox
		SET published_at = CURRENT_TIMESTAMP
		WHERE id = ? AND published_at IS NULL
	`, id)
	return err
}
