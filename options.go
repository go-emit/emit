package emit

import "time"

// Option configures a [Bus].
type Option func(*busOpts)

// WithMetrics provides a [Metrics] implementation for observability.
// Use the built-in [Stats] type for development/testing, or implement
// [Metrics] to bridge to Prometheus, OpenTelemetry, etc.
func WithMetrics(m Metrics) Option {
	return func(o *busOpts) { o.metrics = m }
}

// WithRecover sets a function called when a synchronous handler panics.
// p is the value passed to panic().
//
// Without this option, panics from synchronous handlers propagate to
// the caller of Publish (standard Go behavior). Async handler panics are
// always caught to protect the worker goroutine — they are passed to the
// handler's [WithErrorHandler] callback as an [ErrHandlerPanic] error.
//
// The callback must be safe to call concurrently.
func WithRecover(fn func(topic string, subscriptionID uint64, recovered any)) Option {
	return func(o *busOpts) { o.onPanic = fn }
}

// SubscribeOption configures a single subscription.
type SubscribeOption func(*subCfg)

// WithAsync makes the subscription asynchronous: events are enqueued on a
// dedicated channel and processed by a goroutine owned by the [Bus].
// Publish returns immediately without waiting for the handler.
//
// bufferSize is the depth of the event queue. Pass 0 to use the default (64).
// When the buffer is full, new events are dropped: [Metrics.Dropped] is called
// and the handler's [WithErrorHandler] callback (if set) receives [ErrBufferFull].
//
// Tip: size the buffer to absorb the largest expected burst between handler
// invocations. If your handler takes 10 ms and publish rate is 100 Hz,
// a buffer of 4 is sufficient; 64 gives comfortable headroom.
func WithAsync(bufferSize int) SubscribeOption {
	return func(c *subCfg) {
		c.async = true
		if bufferSize > 0 {
			c.bufferSize = bufferSize
		}
		// bufferSize == 0 keeps the default set by defaultSubCfg().
	}
}

// WithTimeout sets a per-invocation deadline on the handler.
// The handler receives a derived context that is cancelled after d.
// If the handler respects ctx.Done() it will return context.DeadlineExceeded,
// which is included in [PublishError] for synchronous handlers, or delivered
// to [WithErrorHandler] for async handlers.
func WithTimeout(d time.Duration) SubscribeOption {
	return func(c *subCfg) { c.timeout = d }
}

// WithPriority sets the dispatch priority for this handler.
// Handlers with higher priority values run before those with lower values.
// Handlers sharing the same priority run in registration order.
// Default priority is 0.
func WithPriority(p int) SubscribeOption {
	return func(c *subCfg) { c.priority = p }
}

// WithErrorHandler sets a callback invoked when:
//   - An async handler returns a non-nil error.
//   - An async handler panics (error wraps [ErrHandlerPanic]).
//   - The async buffer is full and an event is dropped (error is [ErrBufferFull]).
//
// The callback must be safe to call concurrently.
func WithErrorHandler(fn func(error)) SubscribeOption {
	return func(c *subCfg) { c.onError = fn }
}

// WithFilter sets a per-subscription predicate. If predicate returns false
// for an event, the handler (and its middleware chain) is skipped entirely —
// no error is returned and other subscribers still receive the event.
//
// The filter is the outermost layer: it runs before any middleware registered
// via [TypedTopic.Use], so a filtered event incurs no middleware overhead.
//
// Example: only handle high-value orders on this subscriber:
//
//	topic.Subscribe(handler, emit.WithFilter(func(o Order) bool {
//	    return o.Total > 1000
//	}))
func WithFilter[E any](predicate func(E) bool) SubscribeOption {
	return func(c *subCfg) {
		c.filterFn = func(v any) bool { return predicate(v.(E)) }
	}
}
