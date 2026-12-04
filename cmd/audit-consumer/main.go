package main

import (
	"context"
	"errors"
	"log"
	"time"

	"webhook-delivery-broker/internal/audit"
	"webhook-delivery-broker/internal/bus"
	"webhook-delivery-broker/internal/group"
	"webhook-delivery-broker/internal/poll"
	"webhook-delivery-broker/internal/sqlite"

	"github.com/nats-io/nats.go/jetstream"
)

const durable = "audit"

// main consumes user events for the audit group.
func main() {
	ctx, stop := poll.Context()
	defer stop()

	db, path, err := sqlite.OpenApp()
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	client, err := bus.Connect(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	cons, err := client.Consumer(ctx, durable)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s consuming %s for %s", durable, bus.Subject, path)

	group.Run(ctx, durable, cons, time.Second, func(ctx context.Context, msg jetstream.Msg) error {
		id, err := group.OutboxID(msg)
		if err != nil {
			return group.Drop{Err: err}
		}
		err = audit.Record(ctx, db, id, msg.Data())
		if errors.Is(err, audit.ErrPermanent) {
			return group.Drop{Err: err}
		}
		if err != nil {
			return err
		}
		log.Printf("%s recorded outbox %d", durable, id)
		return nil
	})
}
