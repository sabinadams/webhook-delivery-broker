package group

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Drop marks an error as permanent. The message is terminated so the group
// stops redelivering it.
type Drop struct {
	Err error
}

func (d Drop) Error() string { return d.Err.Error() }

func (d Drop) Unwrap() error { return d.Err }

// OutboxID reads the outbox id the publisher set as the JetStream message id.
func OutboxID(msg jetstream.Msg) (int64, error) {
	raw := msg.Headers().Get(nats.MsgIdHdr)
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id < 1 {
		return 0, fmt.Errorf("outbox id %q", raw)
	}
	return id, nil
}

// Run pulls messages for one durable consumer. A nil error from handle acks
// the message. A Drop terminates it. Any other error naks it so this group
// receives it again on its own backoff. The outbox row is already published.
func Run(ctx context.Context, name string, cons jetstream.Consumer, wait time.Duration, handle func(context.Context, jetstream.Msg) error) {
	for {
		if ctx.Err() != nil {
			return
		}
		batch, err := cons.Fetch(20, jetstream.FetchMaxWait(wait))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("%s: fetch: %v", name, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			continue
		}
		for msg := range batch.Messages() {
			err := handle(ctx, msg)
			if err == nil {
				if ackErr := msg.Ack(); ackErr != nil {
					log.Printf("%s: ack: %v", name, ackErr)
				}
				continue
			}
			var drop Drop
			if errors.As(err, &drop) {
				log.Printf("%s: drop: %v", name, err)
				if termErr := msg.Term(); termErr != nil {
					log.Printf("%s: term: %v", name, termErr)
				}
				continue
			}
			log.Printf("%s: %v", name, err)
			if nakErr := msg.NakWithDelay(wait); nakErr != nil {
				log.Printf("%s: nak: %v", name, nakErr)
			}
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
			log.Printf("%s: %v", name, err)
		}
	}
}
