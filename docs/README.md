# The broker

This repository publishes each outbox record to NATS JetStream. Consumer groups then read that stream on their own. The [project README](../README.md) is the short version. The sibling project `webhook-delivery-service` keeps the database-only relay, where `published_at` means deliveries have been queued and a second reader cannot share that column. Use that project when this broker is more infrastructure than the workload needs. [When the broker is too much](#when-the-broker-is-too-much) is that boundary.

## End to end

The request path does not talk to the broker. If NATS is down, the user write still commits, and the outbox row waits for the publisher.

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant DB as app.db
    participant Publisher as Outbox publisher
    participant NATS as user.events
    participant Webhooks as Group webhook-delivery
    participant Worker as Delivery worker
    participant Audit as Group audit

    Client->>API: Create, update, or delete a user
    API->>DB: Commit the users row and event_outbox together
    API-->>Client: HTTP response

    Publisher->>DB: Read unpublished event_outbox rows
    Publisher->>NATS: Publish the payload, message id = outbox id
    NATS-->>Publisher: Ack
    Publisher->>DB: Set published_at

    NATS->>Webhooks: Deliver to this group's cursor
    Webhooks->>DB: Insert deliveries for subscribed webhooks
    Webhooks->>NATS: Ack
    Worker->>DB: Claim due deliveries and POST each URL

    NATS->>Audit: Deliver the same record to this group's cursor
    Audit->>DB: Insert audit_log
    Audit->>NATS: Ack
```

A crash after the broker ack and before `published_at` is set publishes the record again. The stream keeps a 24 hour duplicate window on the message id. Consumers also treat the outbox id as an idempotency key: `deliveries` is unique on `(outbox_id, webhook_id)`, and `audit_log` is unique on `outbox_id`.

`user.deleted` still stores the subscribed webhooks on the payload. The cascade delete removes those rows in the API transaction, and a consumer that runs later cannot look them up.

## Who consumes the stream

One subject, `user.events`, on the stream `USER_EVENTS`. Each group is a durable consumer with its own ack cursor, so a slow audit consumer does not hold up webhook delivery, and a new group can be added with a new durable name.

```mermaid
flowchart LR
    publisher[Outbox publisher] --> subject[user.events]
    subject --> webhooks[webhook-delivery]
    subject --> audit[audit]
    subject --> more[further groups]
    webhooks -->|writes a row per URL| queue
    queue --> worker[Delivery worker]
    worker --> urls[Subscribed webhook URLs]
    audit -->|writes a row| log

    subgraph appdb ["app.db"]
        queue[deliveries]
        log[audit_log]
    end
```

| Piece | Responsibility |
| --- | --- |
| API | Commit the business change and the outbox row. No broker call |
| Outbox publisher | The only process that sets `published_at`, and only after JetStream accepts the message |
| `user.events` | The log other groups read. Message id is the outbox id |
| `webhook-delivery` | Resolve `webhook_events`, queue a delivery per match, ack |
| Delivery worker | POST those rows, retry with jitter, dead-letter. Failures stay in this group |
| `audit` | Append the event. A failed insert naks, and only this group is redelivered |
| Any other group | A new durable consumer on the same stream |

## How a group reacts to failure

The publisher does not rewind `published_at` when a consumer fails.

The webhook group acks after the `deliveries` insert. HTTP failures are that group's problem: the worker retries with equal jitter until `DELIVERY_MAX_ATTEMPTS`, then writes `delivery_dead_letters` and sets the row `dead`. A redelivered NATS message inserts nothing new and acks again. A database error while inserting naks the message, and JetStream redelivers it to `webhook-delivery` on that consumer's backoff (1s, 2s, 5s, then the attempt limit).

The audit group acks after the `audit_log` insert. A database error naks, and JetStream redelivers it to `audit` only. The webhook group is unaffected.

A payload that cannot be parsed is terminated for that group so it does not cycle until the attempt limit.

## What stays the same

The outbox remains the source of the event. JetStream is a copy made after commit, which is what makes several consumer groups possible without giving up the guarantee that a user change and its event succeed or fail together.

## When the broker is too much

NATS, a stream, and a durable consumer per group are extra processes to run and extra cursors to reason about. They pay off when more than one group must see each event, or when polling the outbox and the delivery queue is the limit. They are extra weight when webhook delivery is still the only consumer and the poll loop keeps up.

```mermaid
flowchart TD
    start[A user event to deliver] --> groups{Does more than one group need the event?}
    groups -->|Yes| stay[Keep this broker]
    groups -->|No| slow{Is polling the outbox or deliveries the bottleneck?}
    slow -->|Yes| stay
    slow -->|No| simple[Use webhook-delivery-service]
```

`webhook-delivery-service` is that simpler pipeline. One SQLite file holds the users, the outbox, and the delivery queue. The relay matches subscriptions and inserts `deliveries` in the same transaction that sets `published_at`. The worker POSTs those rows. There is no broker process. `published_at` means the deliveries have been queued, so a second reader cannot share that column.

