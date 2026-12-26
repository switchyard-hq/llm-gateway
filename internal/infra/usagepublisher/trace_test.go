package usagepublisher

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// TestPublisher_CarriesTheRequestsTrace: the record carries the request's
// trace context, so usage-ledger's work on it joins the same trace.
func TestPublisher_CarriesTheRequestsTrace(t *testing.T) {
	t.Parallel()
	tracer := sdktrace.NewTracerProvider().Tracer("test")
	producer := &fakeProducer{}
	ctx, request := tracer.Start(t.Context(), "POST /v1/chat/completions")
	New(producer, propagation.TraceContext{}, slog.New(slog.DiscardHandler)).Publish(ctx, testEvent())
	request.End()
	require.Len(t, producer.records, 1)

	carried := propagation.TraceContext{}.Extract(t.Context(), headers{producer.records[0]})
	assert.Equal(t, request.SpanContext().TraceID(), trace.SpanContextFromContext(carried).TraceID())
	assert.Equal(t, request.SpanContext().SpanID(), trace.SpanContextFromContext(carried).SpanID())
}

func TestHeaders_SetReplacesAndKeysLists(t *testing.T) {
	t.Parallel()
	record := &kgo.Record{Headers: []kgo.RecordHeader{{Key: "request_id", Value: []byte("req-1")}}}
	carrier := headers{record}
	carrier.Set("traceparent", "a")
	carrier.Set("traceparent", "b")
	assert.Equal(t, "b", carrier.Get("traceparent"))
	assert.Empty(t, carrier.Get("missing"))
	assert.Equal(t, []string{"request_id", "traceparent"}, carrier.Keys())
}
