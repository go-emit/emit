// Package otel provides OpenTelemetry integration for the emit event bus.
//
// It is a separate module (github.com/go-emit/emit/otel) so that importing the
// core emit package does not pull in OTel dependencies for projects that do not
// need them.
//
// # Metrics
//
// [NewMetrics] creates an [emit.Metrics] implementation backed by OTel
// instruments. Pass the result to [emit.WithMetrics] when constructing the bus:
//
//	m, err := otelemit.NewMetrics(meter)
//	bus := emit.New(emit.WithMetrics(m))
//
// # Tracing
//
// [TraceMiddleware] creates a span for each handler invocation and propagates
// the trace context stored in the event's context:
//
//	orders := emit.NewTopic[Order](bus, "order.placed")
//	orders.Use(otelemit.TraceMiddleware[Order](tracer, "order.placed"))
package otel

import (
	"context"
	"time"

	"github.com/go-emit/emit"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const instrScope = "github.com/go-emit/emit/otel"

var (
	attrTopic  = attribute.Key("emit.topic")
	attrStatus = attribute.Key("emit.status")
)

// Metrics implements [emit.Metrics] using OpenTelemetry instruments.
// Create with [NewMetrics].
type Metrics struct {
	published metric.Int64Counter
	handled   metric.Int64Counter
	dropped   metric.Int64Counter
	duration  metric.Float64Histogram
}

// NewMetrics creates a Metrics that records to meter.
// Returns an error if any instrument fails to register.
func NewMetrics(meter metric.Meter) (*Metrics, error) {
	published, err := meter.Int64Counter(
		"emit.published",
		metric.WithDescription("Total number of Publish calls, by topic."),
		metric.WithUnit("{event}"),
	)
	if err != nil {
		return nil, err
	}

	handled, err := meter.Int64Counter(
		"emit.handled",
		metric.WithDescription("Total handler invocations, by topic and status (ok|error)."),
		metric.WithUnit("{invocation}"),
	)
	if err != nil {
		return nil, err
	}

	dropped, err := meter.Int64Counter(
		"emit.dropped",
		metric.WithDescription("Events dropped due to a full async buffer, by topic."),
		metric.WithUnit("{event}"),
	)
	if err != nil {
		return nil, err
	}

	dur, err := meter.Float64Histogram(
		"emit.handler_duration",
		metric.WithDescription("Handler execution time, by topic."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 5),
	)
	if err != nil {
		return nil, err
	}

	return &Metrics{
		published: published,
		handled:   handled,
		dropped:   dropped,
		duration:  dur,
	}, nil
}

func (m *Metrics) Published(topic string) {
	m.published.Add(context.Background(), 1, metric.WithAttributes(attrTopic.String(topic)))
}

func (m *Metrics) Handled(topic string, d time.Duration, err error) {
	status := "ok"
	if err != nil {
		status = "error"
	}
	attrs := metric.WithAttributes(attrTopic.String(topic), attrStatus.String(status))
	m.handled.Add(context.Background(), 1, attrs)
	m.duration.Record(context.Background(), d.Seconds(), metric.WithAttributes(attrTopic.String(topic)))
}

func (m *Metrics) Dropped(topic string) {
	m.dropped.Add(context.Background(), 1, metric.WithAttributes(attrTopic.String(topic)))
}

// TraceMiddleware returns a [emit.MiddlewareFunc] that creates an OTel span for
// each handler invocation. The span is named "emit.handle <topicName>" and
// inherits the trace context from the event's context (populated by the
// publisher if it holds an active span).
//
// Errors returned by the handler are recorded on the span and its status is
// set to Error.
//
//	orders.Use(otelemit.TraceMiddleware[Order](otel.Tracer("my-service"), "order.placed"))
func TraceMiddleware[E any](tracer trace.Tracer, topicName string) emit.MiddlewareFunc[E] {
	spanName := "emit.handle " + topicName
	topicAttr := trace.WithAttributes(attribute.String("emit.topic", topicName))

	return func(next emit.HandlerFunc[E]) emit.HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			ctx, span := tracer.Start(ctx, spanName, topicAttr)
			defer span.End()

			err := next(ctx, event)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return err
		}
	}
}

// compile-time check: *Metrics must satisfy emit.Metrics.
var _ emit.Metrics = (*Metrics)(nil)
