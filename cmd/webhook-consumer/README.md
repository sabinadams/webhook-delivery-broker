# Webhook consumer

Durable JetStream consumer `webhook-delivery` on `user.events`. For each record it inserts one `deliveries` row per webhook subscribed to that event, then acks. A second delivery of the same outbox id inserts nothing and acks again.

`user.created` and `user.updated` load webhooks whose `webhook_events` row matches the event. `user.deleted` uses the webhook snapshot stored on the payload, because those rows are already gone.

HTTP calls, retries, and dead letters belong to the [delivery worker](../delivery-worker/README.md). A failed POST does not nak this message and does not clear `published_at`. A database error while inserting does nak, and JetStream redelivers the record to this consumer only.

From the repository root:

```bash
go run ./cmd/migrate
go run ./cmd/webhook-consumer
```

`docker compose up` starts this as the `webhook-consumer` service.

## Environment

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_DB` | `data/app/app.db` | Database holding `webhooks`, `webhook_events`, and `deliveries` |
| `NATS_URL` | `nats://127.0.0.1:4222` | JetStream server |
