package emit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
)

type correlationKey struct{}

// CorrelationID returns the correlation ID stored in ctx by [WithCorrelationID]
// or injected by [CorrelationMiddleware], or "" if none is present.
func CorrelationID(ctx context.Context) string {
	v, _ := ctx.Value(correlationKey{}).(string)
	return v
}

// WithCorrelationID returns a new context carrying the given correlation ID.
// Use this to propagate an existing trace or request ID into the event context
// before calling Publish:
//
//	ctx = emit.WithCorrelationID(ctx, requestID)
//	orders.Publish(ctx, event)
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationKey{}, id)
}

func newCorrelationID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// CorrelationMiddleware returns a [MiddlewareFunc] that ensures every handler
// invocation has a correlation ID in its context. If the incoming context
// already carries one (via [WithCorrelationID]) it is propagated unchanged;
// otherwise a new random 16-hex-character ID is injected.
//
// Retrieve the ID inside any handler or downstream middleware with [CorrelationID]:
//
//	topic.Use(emit.CorrelationMiddleware[Order]())
//	topic.Subscribe(func(ctx context.Context, o Order) error {
//	    id := emit.CorrelationID(ctx)
//	    slog.InfoContext(ctx, "handling order", "correlation_id", id)
//	    return nil
//	})
func CorrelationMiddleware[E any]() MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			if CorrelationID(ctx) == "" {
				ctx = WithCorrelationID(ctx, newCorrelationID())
			}
			return next(ctx, event)
		}
	}
}
