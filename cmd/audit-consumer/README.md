# Audit consumer

Durable JetStream consumer `audit` on `user.events`. For each record it inserts one `audit_log` row and acks. The outbox id is unique, so a redelivery is a no-op.

A failed insert naks the message. JetStream redelivers it to this consumer on its own backoff. The webhook group is unaffected, and `published_at` stays set.

A payload that cannot be parsed is terminated for this group.

From the repository root:

```bash
go run ./cmd/migrate
go run ./cmd/audit-consumer
```

`docker compose up` starts this as the `audit-consumer` service.

## Environment

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_DB` | `data/app/app.db` | Database holding `audit_log` |
| `NATS_URL` | `nats://127.0.0.1:4222` | JetStream server |
