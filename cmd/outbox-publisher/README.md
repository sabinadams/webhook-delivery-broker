# Outbox publisher

Polls `event_outbox` for rows with `published_at` still null and publishes each payload to the JetStream subject `user.events`. The JetStream message id is the outbox id. `published_at` is set after that publish returns, one row at a time, oldest first. A failure stops the chunk so a later row is not published ahead of an earlier one.

This process does not match webhooks and does not insert `deliveries`. Consumer groups do that after they receive the record.

From the repository root, with NATS JetStream running and the database migrated:

```bash
go run ./cmd/migrate
go run ./cmd/outbox-publisher
```

`docker compose up` starts this as the `outbox-publisher` service. It waits until the app has migrated the database, then connects to `nats://nats:4222`.

A full chunk is polled again immediately. A short chunk waits `OUTBOX_POLL_INTERVAL`.

## Environment

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_DB` | `data/app/app.db` | Database holding `event_outbox` |
| `NATS_URL` | `nats://127.0.0.1:4222` | JetStream server |
| `OUTBOX_CHUNK` | `100` | Maximum unpublished rows read per poll |
| `OUTBOX_POLL_INTERVAL` | `1s` | Wait after a poll that was not full |
