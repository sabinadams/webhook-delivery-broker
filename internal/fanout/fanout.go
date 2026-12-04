package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// ErrPermanent means the record cannot be applied and should not be retried.
var ErrPermanent = errors.New("permanent")

type eventPayload struct {
	Type string `json:"type"`
	Data struct {
		ID int64 `json:"id"`
	} `json:"data"`
	Webhooks []struct {
		ID     int64  `json:"id"`
		UserID int64  `json:"user_id"`
		URL    string `json:"url"`
		Secret string `json:"secret"`
	} `json:"webhooks"`
}

type webhook struct {
	ID     int64
	UserID int64
	URL    string
	Secret string
}

// Accept inserts one pending delivery per webhook subscribed to this event.
// A repeated call for the same outbox id inserts nothing new. user.deleted
// uses the webhooks stored on the payload.
func Accept(ctx context.Context, db *sql.DB, outboxID int64, payload []byte) error {
	var body eventPayload
	if err := json.Unmarshal(payload, &body); err != nil {
		return fmt.Errorf("outbox %d: %w", outboxID, errors.Join(ErrPermanent, err))
	}
	if body.Type == "" {
		return fmt.Errorf("outbox %d: %w", outboxID, errors.Join(ErrPermanent, errors.New("missing type")))
	}

	hooks, err := targets(ctx, db, body)
	if err != nil {
		return err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, hook := range hooks {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO deliveries (outbox_id, webhook_id, user_id, url, secret, subject, payload)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (outbox_id, webhook_id) DO NOTHING
		`, outboxID, hook.ID, hook.UserID, hook.URL, hook.Secret, body.Type, string(payload)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func targets(ctx context.Context, db *sql.DB, body eventPayload) ([]webhook, error) {
	if body.Type == "user.deleted" {
		hooks := make([]webhook, 0, len(body.Webhooks))
		for _, hook := range body.Webhooks {
			hooks = append(hooks, webhook{
				ID: hook.ID, UserID: hook.UserID, URL: hook.URL, Secret: hook.Secret,
			})
		}
		return hooks, nil
	}
	if body.Data.ID == 0 {
		return nil, nil
	}
	byUser, err := webhooksForUsers(ctx, db, body.Data.ID, body.Type)
	if err != nil {
		return nil, err
	}
	return byUser, nil
}

func webhooksForUsers(ctx context.Context, db *sql.DB, userID int64, subject string) ([]webhook, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT w.id, w.user_id, w.url, w.secret
		FROM webhooks AS w
		JOIN webhook_events AS e ON e.webhook_id = w.id
		WHERE w.user_id = ? AND e.event = ?
		ORDER BY w.id
	`, userID, subject)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hooks []webhook
	for rows.Next() {
		var hook webhook
		if err := rows.Scan(&hook.ID, &hook.UserID, &hook.URL, &hook.Secret); err != nil {
			return nil, err
		}
		hooks = append(hooks, hook)
	}
	return hooks, rows.Err()
}
