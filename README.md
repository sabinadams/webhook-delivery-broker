# Webhook delivery, with a broker

A user change becomes an HTTP call to the webhooks subscribed to that event. The event is written in the same database transaction as the change. A publisher copies it onto NATS JetStream, and each consumer group reads that stream on its own.

The API never talks to NATS. If the broker is down, the user write still commits and the outbox row waits. `published_at` means JetStream accepted the record. After that, each consumer group processes the event and handles its own failures.

The database-only version of this pipeline, where one relay is the only reader of the outbox, is the sibling project `webhook-delivery-service`. Use that project when webhook delivery is the only consumer and the poll loop keeps up. [When the broker is too much](docs/README.md#when-the-broker-is-too-much) is that boundary.

## How a change becomes a call

The API commits the `users` row and an `event_outbox` row together. The publisher polls unpublished rows and publishes each payload to `user.events`, using the outbox id as the JetStream message id. It sets `published_at` after that publish returns. The `webhook-delivery` group then matches subscriptions and writes one `deliveries` row per URL. The delivery worker reads those rows and POSTs them. The `audit` group writes the same event to `audit_log` on its own cursor.

```mermaid
flowchart LR
    api[API] -->|same transaction| outbox
    outbox --> publisher[Outbox publisher]
    publisher --> nats[user.events]
    nats --> webhooks[webhook-delivery]
    nats --> audit[audit]
    webhooks -->|writes a row per URL| deliveries
    deliveries --> worker[Delivery worker]
    worker --> url[Webhook URL]
    audit -->|writes a row| log

    subgraph appdb ["app.db"]
        outbox[event_outbox]
        deliveries[deliveries]
        log[audit_log]
    end
```

`event_outbox`, `deliveries`, and `audit_log` are tables in the one SQLite file. The webhook group writes `deliveries` after NATS delivers the event, and the worker reads those rows.

Events are `user.created`, `user.updated`, and `user.deleted`. A webhook listens to the subset stored in `webhook_events`. A delete stores the subscribed webhooks on the outbox payload before they cascade away, and the webhook group uses that snapshot for `user.deleted`.

A crash after the broker ack and before `published_at` publishes the record again. JetStream drops a duplicate message id for 24 hours, and both groups treat the outbox id as an idempotency key after that.

A 2xx response marks the delivery `delivered`. Anything else is retried with jitter until the attempt limit, then written to `delivery_dead_letters` with status `dead`. That retry belongs to the webhook group. It does not clear `published_at` or ask the publisher to send the event again. The audit group naks its own message when its insert fails, and JetStream redelivers it to that group only.

The body is signed with HMAC-SHA256 in `X-Webhook-Signature`.

## Processes

| Process | What it does |
| --- | --- |
| [API](cmd/app/README.md) | User and webhook CRUD. Writes the outbox row in the user transaction |
| [Outbox publisher](cmd/outbox-publisher/README.md) | Publishes unpublished rows and sets `published_at` after JetStream accepts them |
| [Webhook consumer](cmd/webhook-consumer/README.md) | Durable consumer `webhook-delivery`. Queues one delivery per subscribed webhook |
| [Audit consumer](cmd/audit-consumer/README.md) | Durable consumer `audit`. Appends each event to `audit_log` |
| [Delivery worker](cmd/delivery-worker/README.md) | POSTs the webhook group's rows, retries, and dead-letters |
| [Desk](web/) | UI for users, webhooks, and the delivery bodies |

`docker compose up` builds these, migrates `data/app/app.db`, and serves them. Host ports are offset from `webhook-delivery-service` so both can run.

| | |
| --- | --- |
| API | <http://127.0.0.1:8081> |
| Desk | <http://127.0.0.1:5174> |
| Webhook Tester | <http://127.0.0.1:8090> |
| NATS | `nats://127.0.0.1:4222` |

`go run ./cmd/seed` inserts three users and their webhooks. It writes those tables only. **New webhook URL** on the desk creates a Webhook Tester session and copies the capture address.

The stream, the two groups, and how a failure stays inside its group are written up in [The broker](docs/README.md).
