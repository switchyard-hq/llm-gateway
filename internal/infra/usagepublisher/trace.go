package usagepublisher

import (
	"go.opentelemetry.io/otel/propagation"
)

// orNoPropagator is propagator, or one that carries nothing.
func orNoPropagator(propagator propagation.TextMapPropagator) propagation.TextMapPropagator {
	if propagator == nil {
		return propagation.NewCompositeTextMapPropagator()
	}
	return propagator
}
