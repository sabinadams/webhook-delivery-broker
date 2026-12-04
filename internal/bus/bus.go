package bus

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// Subject is the stream every consumer group reads.
	Subject = "user.events"
	// stream is the JetStream stream that retains those records.
	stream = "USER_EVENTS"
)

// Client publishes outbox records and opens durable consumers on the stream.
type Client struct {
	nc *nats.Conn
	js jetstream.JetStream
}

// Connect dials NATS_URL (default nats://127.0.0.1:4222) and ensures the
// user-events stream exists. It retries until ctx is canceled.
func Connect(ctx context.Context) (*Client, error) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	var last error
	for {
		nc, err := nats.Connect(url,
			nats.Name("webhook-delivery-broker"),
			nats.Timeout(2*time.Second),
			nats.MaxReconnects(-1),
		)
		if err == nil {
			js, err := jetstream.New(nc)
			if err != nil {
				nc.Close()
				return nil, err
			}
			client := &Client{nc: nc, js: js}
			if err := client.ensureStream(ctx); err != nil {
				nc.Close()
				return nil, err
			}
			return client, nil
		}
		last = err
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("connect %s: %w", url, last)
		case <-time.After(time.Second):
		}
	}
}

// Close closes the connection.
func (c *Client) Close() {
	c.nc.Close()
}

// Publish sends payload to the user-events subject. msgID is the outbox id,
// which JetStream uses to drop a republish of the same record.
func (c *Client) Publish(ctx context.Context, payload []byte, msgID string) error {
	_, err := c.js.Publish(ctx, Subject, payload, jetstream.WithMsgID(msgID))
	return err
}

// Consumer returns the named durable consumer, creating it when missing.
// Each name keeps its own ack cursor on the stream.
func (c *Client) Consumer(ctx context.Context, durable string) (jetstream.Consumer, error) {
	return c.js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable:    durable,
		AckPolicy:  jetstream.AckExplicitPolicy,
		AckWait:    30 * time.Second,
		MaxDeliver: 4,
		BackOff: []time.Duration{
			time.Second,
			2 * time.Second,
			5 * time.Second,
		},
	})
}

func (c *Client) ensureStream(ctx context.Context) error {
	_, err := c.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       stream,
		Subjects:   []string{Subject},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		Duplicates: 24 * time.Hour,
	})
	return err
}
