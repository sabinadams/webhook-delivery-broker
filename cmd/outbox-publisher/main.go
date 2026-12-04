package main

import (
	"context"
	"log"
	"time"

	"webhook-delivery-broker/internal/bus"
	"webhook-delivery-broker/internal/env"
	"webhook-delivery-broker/internal/poll"
	"webhook-delivery-broker/internal/publish"
	"webhook-delivery-broker/internal/sqlite"
)

// main publishes unpublished outbox rows until the process is signaled to stop.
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

	chunk, err := env.Int("OUTBOX_CHUNK", 100)
	if err != nil {
		log.Fatal(err)
	}
	interval, err := env.Duration("OUTBOX_POLL_INTERVAL", time.Second)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("publishing %s to %s in chunks of %d", path, bus.Subject, chunk)

	poll.Run(ctx, interval, func(ctx context.Context) bool {
		n, err := publish.Poll(ctx, db, client, chunk)
		if err != nil {
			log.Printf("publish: %v", err)
			return false
		}
		if n > 0 {
			log.Printf("published %d outbox records", n)
		}
		return n == chunk
	})
}
