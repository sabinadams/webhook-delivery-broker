package audit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// ErrPermanent means the record cannot be stored and should not be retried.
var ErrPermanent = errors.New("permanent")

// Record appends the event to audit_log. A repeated outbox id is a no-op.
func Record(ctx context.Context, db *sql.DB, outboxID int64, payload []byte) error {
	var body struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("outbox %d: %w", outboxID, errors.Join(ErrPermanent, err))
	}
	if body.Type == "" {
		return fmt.Errorf("outbox %d: %w", outboxID, errors.Join(ErrPermanent, errors.New("missing type")))
	}
	_, err := db.ExecContext(ctx, `
		INSERT INTO audit_log (outbox_id, subject, payload)
		VALUES (?, ?, ?)
		ON CONFLICT (outbox_id) DO NOTHING
	`, outboxID, body.Type, string(payload))
	return err
}
