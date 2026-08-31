package otel_test

import (
	"context"
	"errors"
	"testing"

	"github.com/go-emit/emit"
	otelemit "github.com/go-emit/emit/otel"
	"go.opentelemetry.io/otel/metric/noop"
	nooptrace "go.opentelemetry.io/otel/trace/noop"
)

func TestNewMetricsRegisters(t *testing.T) {
	meter := noop.NewMeterProvider().Meter("test")
	m, err := otelemit.NewMetrics(meter)
	if err != nil {
		t.Fatalf("NewMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("expected non-nil Metrics")
	}
}

func TestMetricsSatisfiesInterface(t *testing.T) {
	meter := noop.NewMeterProvider().Meter("test")
	m, _ := otelemit.NewMetrics(meter)

	// Use as emit.Metrics — compile-time check is in otel.go; this is runtime.
	bus := emit.New(emit.WithMetrics(m))
	topic := emit.NewTopic[int](bus, "otel-metrics")

	topic.Subscribe(func(_ context.Context, _ int) error { return nil })
	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("Publish: %v", err)
	}
	bus.Close()
}

func TestTraceMiddlewareSuccess(t *testing.T) {
	tracer := nooptrace.NewTracerProvider().Tracer("test")
	bus := emit.New()
	defer bus.Close()

	topic := emit.NewTopic[int](bus, "otel-trace")
	topic.Use(otelemit.TraceMiddleware[int](tracer, "otel-trace"))

	var handled int
	topic.Subscribe(func(_ context.Context, v int) error {
		handled = v
		return nil
	})

	if err := topic.Publish(context.Background(), 42); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if handled != 42 {
		t.Errorf("handled = %d, want 42", handled)
	}
}

func TestTraceMiddlewareRecordsError(t *testing.T) {
	tracer := nooptrace.NewTracerProvider().Tracer("test")
	bus := emit.New()
	defer bus.Close()

	topic := emit.NewTopic[int](bus, "otel-trace-err")
	topic.Use(otelemit.TraceMiddleware[int](tracer, "otel-trace-err"))

	sentinel := errors.New("handler failed")
	topic.Subscribe(func(_ context.Context, _ int) error { return sentinel })

	err := topic.Publish(context.Background(), 1)
	if !errors.Is(err, sentinel) {
		t.Errorf("expected sentinel in error chain, got %v", err)
	}
}
