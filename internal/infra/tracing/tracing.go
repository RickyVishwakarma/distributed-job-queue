// Package tracing wires OpenTelemetry tracing. Init installs a global
// TracerProvider exporting spans over OTLP/HTTP (e.g. to Jaeger). When no
// endpoint is configured it installs nothing, leaving OTel's built-in no-op
// provider in place — so tracing is fully optional and adds no overhead when
// disabled. Application code obtains tracers via otel.Tracer(...) and is
// oblivious to whether an exporter is present.
package tracing

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// ShutdownFunc flushes and stops the tracer provider. It is always safe to call
// (a no-op when tracing is disabled).
type ShutdownFunc func(context.Context) error

// Init configures global tracing for a service. endpoint is an OTLP/HTTP URL
// such as "http://jaeger:4318"; an empty endpoint disables exporting.
func Init(ctx context.Context, serviceName, endpoint string) (ShutdownFunc, error) {
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}

	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint+"/v1/traces"))
	if err != nil {
		return nil, fmt.Errorf("create otlp exporter: %w", err)
	}

	res, err := resource.New(ctx, resource.WithAttributes(
		semconv.ServiceName(serviceName),
	))
	if err != nil {
		return nil, fmt.Errorf("build resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	// Propagate W3C trace context so a trace started at the API can continue
	// into downstream services.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	return tp.Shutdown, nil
}
