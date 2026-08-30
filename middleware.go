package emit

import (
	"context"
	"fmt"
	"time"
)

// LogMiddleware returns a [MiddlewareFunc] that calls logFn after each handler
// invocation with the event and the handler's return value (nil on success).
//
// logFn is called for every invocation; pass a conditional inside it if you
// want to suppress success logs:
//
//	emit.LogMiddleware[Order](func(ctx context.Context, e Order, err error) {
//	    if err != nil {
//	        slog.ErrorContext(ctx, "order handler failed", "order", e.ID, "err", err)
//	    }
//	})
func LogMiddleware[E any](logFn func(ctx context.Context, event E, err error)) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			err := next(ctx, event)
			logFn(ctx, event, err)
			return err
		}
	}
}

// RecoverMiddleware returns a [MiddlewareFunc] that catches panics from the
// wrapped handler and converts them to errors.
//
// If onPanic is nil, panics are wrapped as [ErrHandlerPanic] errors.
// If onPanic is non-nil, it receives the event and the panic value and its
// return value becomes the handler's error.
//
// Note: if you also set [WithRecover] on the Bus, bus-level recovery fires
// only when a panic is NOT caught by RecoverMiddleware first.
//
//	topic.Use(emit.RecoverMiddleware[Order](func(e Order, p any) error {
//	    slog.Error("handler panic", "order", e.ID, "panic", p)
//	    return fmt.Errorf("recovered: %v", p)
//	}))
func RecoverMiddleware[E any](onPanic func(event E, recovered any) error) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) (err error) {
			defer func() {
				if p := recover(); p != nil {
					if onPanic != nil {
						err = onPanic(event, p)
					} else {
						err = fmt.Errorf("%w: %v", ErrHandlerPanic, p)
					}
				}
			}()
			return next(ctx, event)
		}
	}
}

// RetryMiddleware returns a [MiddlewareFunc] that retries the wrapped handler
// on error up to maxAttempts times (including the first attempt).
//
// Between retries the middleware sleeps for delay, or skips the sleep if
// delay is 0. Context cancellation is respected between attempts.
//
// If maxAttempts < 1 it is treated as 1 (no retries, just the first attempt).
//
//	topic.Use(emit.RetryMiddleware[Order](3, 100*time.Millisecond))
func RetryMiddleware[E any](maxAttempts int, delay time.Duration) MiddlewareFunc[E] {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			var err error
			for attempt := range maxAttempts {
				if err = next(ctx, event); err == nil {
					return nil
				}
				if attempt < maxAttempts-1 && delay > 0 {
					timer := time.NewTimer(delay)
					select {
					case <-ctx.Done():
						timer.Stop()
						return ctx.Err()
					case <-timer.C:
					}
				}
			}
			return err
		}
	}
}
