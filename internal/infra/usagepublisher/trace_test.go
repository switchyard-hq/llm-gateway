package usagepublisher

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/switchyard-hq/go-service-kit/kafka"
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

	carried := propagation.TraceContext{}.Extract(t.Context(), kafka.RecordHeaders{Record: producer.records[0]})
	assert.Equal(t, request.SpanContext().TraceID(), trace.SpanContextFromContext(carried).TraceID())
	assert.Equal(t, request.SpanContext().SpanID(), trace.SpanContextFromContext(carried).SpanID())
}
