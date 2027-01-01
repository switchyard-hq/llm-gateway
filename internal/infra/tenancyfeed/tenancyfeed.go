// Package tenancyfeed turns team-manager's tenancy events on Kafka into
// change signals: the gateway reloads its access snapshot when a team or
// key changes, instead of waiting for its next poll.
package tenancyfeed

import (
	"context"
	"errors"
	"log/slog"

	"github.com/switchyard-hq/go-service-kit/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Topic is where team-manager publishes tenancy events
// (resources/contracts/events/tenancy-event.v1.json).
const Topic = "switchyard.tenancy.v1"

// fetcher is the part of a Kafka consumer Watch uses; *kgo.Client is one.
type fetcher interface {
	PollFetches(ctx context.Context) kgo.Fetches
}

// Watch reads consumer until ctx ends and signals changes once per batch of
// records. The signal never blocks: if one is already waiting, the reload
// it triggers will see this change too.
func Watch(ctx context.Context, consumer fetcher, changes chan<- struct{}, log *slog.Logger) {
	for {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.WarnContext(ctx, "change feed fetch failed",
					slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
			}
		})
		if fetches.NumRecords() == 0 {
			continue
		}
		select {
		case changes <- struct{}{}:
		default:
		}
	}
}

// Connect opens a consumer of Topic that starts at its end, with no consumer
// group: every replica reads every record from now on, as each must reload
// its own keys. Close it when done.
func Connect(ctx context.Context, brokers []string, clientID string) (*kgo.Client, error) {
	return kafka.Connect(ctx, brokers, clientID, //nolint:wrapcheck // the kit's error says what failed
		kgo.ConsumeTopics(Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
}
