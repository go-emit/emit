// Package emit provides a generic, type-safe in-process event bus for Go.
//
// # Core concepts
//
// A [Bus] coordinates named topics and owns the goroutines that back async
// handlers. Create one with [New] and close it with [Bus.Close] when done.
//
// A [TypedTopic] is a strongly-typed publish/subscribe channel for a single
// event type. Create topics with [NewTopic]; the type parameter E is the event.
//
// A [Subscription] is the handle returned by [TypedTopic.Subscribe].
// Call [Subscription.Unsubscribe] to deregister.
//
// # Quick start
//
//	bus := emit.New()
//	defer bus.Close()
//
//	type OrderPlaced struct{ ID string; Total float64 }
//
//	orders := emit.NewTopic[OrderPlaced](bus, "order.placed")
//
//	sub := orders.Subscribe(func(ctx context.Context, e OrderPlaced) error {
//	    log.Printf("order %s: $%.2f", e.ID, e.Total)
//	    return nil
//	})
//	defer sub.Unsubscribe()
//
//	orders.Publish(ctx, OrderPlaced{ID: "ord-1", Total: 99.99})
//
// # Sync vs async dispatch
//
// By default handlers are synchronous: they run in the calling goroutine and
// Publish blocks until all complete. Register with [WithAsync] to run a handler
// in its own goroutine with a buffered channel between publisher and handler.
// Async handlers never block the publisher; events are dropped (and
// [Metrics.Dropped] called) when their buffer is full.
//
// # Error handling
//
// Synchronous handlers that return errors are collected into a *[PublishError]
// returned by Publish. Async handler errors are delivered to the handler's
// error callback ([WithErrorHandler]) or silently dropped if none is set.
//
// # Thread safety
//
// All exported types are safe for concurrent use.
package emit

import "context"

// HandlerFunc is the signature every event handler must satisfy.
type HandlerFunc[E any] func(ctx context.Context, event E) error

// BatchHandlerFunc is the signature for handlers registered via
// [TypedTopic.SubscribeBatch]. It receives a slice of events accumulated
// within either a size limit or a time window, whichever fires first.
type BatchHandlerFunc[E any] func(ctx context.Context, events []E) error

// MiddlewareFunc wraps a HandlerFunc to add cross-cutting behaviour such as
// logging, panic recovery, retrying, or tracing.
//
// Apply middleware to a topic with [TypedTopic.Use]; earlier entries in the
// slice are outermost (run first before the handler, last after).
// Built-in implementations: [LogMiddleware], [RecoverMiddleware], [RetryMiddleware].
type MiddlewareFunc[E any] func(next HandlerFunc[E]) HandlerFunc[E]
