//go:build integration

package tenancyfeed

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/switchyard-hq/go-service-kit/containertest"
	"github.com/switchyard-hq/go-service-kit/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestConnect_StartsAtTheEnd: a consumer sees only the records written after
// it joined, which is what a change signal needs.
func TestConnect_StartsAtTheEnd(t *testing.T) {
	t.Parallel()
	broker, err := containertest.StartKafka(t.Context(), 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = broker.Stop(context.WithoutCancel(t.Context())) })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	brokers := []string{broker.Addr}
	producer, err := kafka.NewProducer(ctx, brokers, "team-manager")
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	require.NoError(t, kafka.EnsureTopic(ctx, producer, kafka.Topic{Name: Topic, Partitions: 1, Replicas: 1}))
	produce := func(value string) {
		require.NoError(t, producer.ProduceSync(ctx, &kgo.Record{Topic: Topic, Value: []byte(value)}).FirstErr())
	}
	produce("before")

	consumer, err := Connect(ctx, brokers, "llm-gateway")
	require.NoError(t, err)
	t.Cleanup(consumer.Close)
	// The consumer finds the end of the partition on its first fetch, at a
	// moment the test does not control: keep writing until records arrive.
	var read []*kgo.Record
	for len(read) == 0 {
		require.NoError(t, ctx.Err(), "no record read")
		produce("after")
		poll, stopPolling := context.WithTimeout(ctx, time.Second)
		read = consumer.PollFetches(poll).Records()
		stopPolling()
	}
	for _, record := range read {
		assert.Equal(t, "after", string(record.Value), "nothing from before the consumer joined")
	}
}
