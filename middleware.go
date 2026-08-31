package emit

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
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

// FilterMiddleware returns a [MiddlewareFunc] that skips the handler when
// predicate returns false. Unlike [WithFilter] (which is per-subscription),
// FilterMiddleware applies to all subscriptions registered after [TypedTopic.Use].
//
//	orders.Use(emit.FilterMiddleware[Order](func(o Order) bool {
//	    return o.Total > 0
//	}))
func FilterMiddleware[E any](predicate func(E) bool) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			if !predicate(event) {
				return nil
			}
			return next(ctx, event)
		}
	}
}

// DeadLetter carries an event that could not be processed successfully,
// together with the final error. Produced by [DeadLetterMiddleware].
type DeadLetter[E any] struct {
	Event E
	Err   error
}

// DeadLetterMiddleware returns a [MiddlewareFunc] that forwards events to dlq
// when the wrapped handler returns a non-nil error. Combine with
// [RetryMiddleware] (outermost) so the dead letter only fires after retries
// are exhausted:
//
//	dlq := emit.NewTopic[emit.DeadLetter[Order]](bus, "orders.dlq")
//	orders.Use(
//	    emit.RetryMiddleware[Order](3, time.Second), // retry first
//	    emit.DeadLetterMiddleware[Order](dlq),       // then dead-letter
//	)
//
// The publish to dlq is best-effort; errors from it are ignored so the
// original error is always returned to the caller unchanged.
func DeadLetterMiddleware[E any](dlq *TypedTopic[DeadLetter[E]]) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			err := next(ctx, event)
			if err != nil {
				_ = dlq.Publish(ctx, DeadLetter[E]{Event: event, Err: err})
			}
			return err
		}
	}
}

// ThrottleMiddleware returns a [MiddlewareFunc] that limits handler invocations
// using a token-bucket algorithm. eventsPerSecond is the sustained rate;
// burst is the maximum number of events that can be handled in a single burst.
//
// When the bucket is empty the event is dropped and [ErrThrottled] is returned.
// No sleeping or blocking occurs — Publish returns immediately.
//
//	// Allow up to 100 events/sec with a burst of 20.
//	topic.Use(emit.ThrottleMiddleware[Order](100, 20))
func ThrottleMiddleware[E any](eventsPerSecond float64, burst int) MiddlewareFunc[E] {
	type bucket struct {
		mu     sync.Mutex
		tokens float64
		last   time.Time
	}
	b := &bucket{tokens: float64(burst), last: time.Now()}
	maxTokens := float64(burst)

	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			b.mu.Lock()
			now := time.Now()
			b.tokens = min(maxTokens, b.tokens+now.Sub(b.last).Seconds()*eventsPerSecond)
			b.last = now
			allowed := b.tokens >= 1
			if allowed {
				b.tokens--
			}
			b.mu.Unlock()

			if !allowed {
				return ErrThrottled
			}
			return next(ctx, event)
		}
	}
}

// DedupeMiddleware returns a [MiddlewareFunc] that skips the handler when an
// event with the same key has already been handled within window.
//
// keyFn extracts a deduplication key from the event (e.g. an order ID).
// Events with distinct keys, or the same key outside the window, are handled
// normally. Duplicate events within the window are silently skipped (nil returned).
//
//	topic.Use(emit.DedupeMiddleware[Order](
//	    func(o Order) string { return o.ID },
//	    5*time.Minute,
//	))
func DedupeMiddleware[E any](keyFn func(E) string, window time.Duration) MiddlewareFunc[E] {
	var (
		mu   sync.Mutex
		seen = make(map[string]time.Time)
	)
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			key := keyFn(event)
			now := time.Now()

			mu.Lock()
			if t, ok := seen[key]; ok && now.Sub(t) < window {
				mu.Unlock()
				return nil // duplicate within window
			}
			seen[key] = now
			// Lazy cleanup: evict expired entries while holding the lock.
			for k, t := range seen {
				if now.Sub(t) >= window {
					delete(seen, k)
				}
			}
			mu.Unlock()

			return next(ctx, event)
		}
	}
}

// TimeoutMiddleware returns a [MiddlewareFunc] that wraps each handler
// invocation with a context deadline of d. The handler must respect
// ctx.Done() to honour the timeout.
//
//	topic.Use(emit.TimeoutMiddleware[Order](500 * time.Millisecond))
func TimeoutMiddleware[E any](d time.Duration) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, event)
		}
	}
}

// SamplingMiddleware returns a [MiddlewareFunc] that processes only a random
// fraction of events. rate must be in [0.0, 1.0]: 1.0 passes every event,
// 0.0 drops all events. Sampled-out events are silently skipped (nil returned).
//
// Useful for high-volume telemetry where processing every event is too expensive:
//
//	topic.Use(emit.SamplingMiddleware[TraceEvent](0.1)) // process 10%
func SamplingMiddleware[E any](rate float64) MiddlewareFunc[E] {
	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			if rand.Float64() >= rate {
				return nil
			}
			return next(ctx, event)
		}
	}
}

// cbState is the state of a [CircuitBreakerMiddleware].
type cbState uint8

const (
	cbClosed   cbState = iota // normal operation
	cbOpen                    // rejecting all events
	cbHalfOpen                // one probe request allowed
)

// CircuitBreakerMiddleware returns a [MiddlewareFunc] that stops calling the
// handler after threshold consecutive failures ("opens" the circuit).
//
// After timeout elapses one probe request is allowed through (half-open). If
// the probe succeeds the circuit closes; if it fails the circuit opens again.
//
// Rejected events return [ErrCircuitOpen].
//
//	// Open after 5 failures; retry after 30 seconds.
//	topic.Use(emit.CircuitBreakerMiddleware[Order](5, 30*time.Second))
func CircuitBreakerMiddleware[E any](threshold int, timeout time.Duration) MiddlewareFunc[E] {
	type cb struct {
		mu       sync.Mutex
		state    cbState
		failures int
		openedAt time.Time
	}
	breaker := &cb{}

	return func(next HandlerFunc[E]) HandlerFunc[E] {
		return func(ctx context.Context, event E) error {
			breaker.mu.Lock()
			switch breaker.state {
			case cbOpen:
				if time.Since(breaker.openedAt) < timeout {
					breaker.mu.Unlock()
					return ErrCircuitOpen
				}
				breaker.state = cbHalfOpen // probe window; fall through to call handler
			case cbHalfOpen:
				// A probe is already in flight; reject concurrent requests.
				breaker.mu.Unlock()
				return ErrCircuitOpen
			}
			breaker.mu.Unlock()

			err := next(ctx, event)

			breaker.mu.Lock()
			defer breaker.mu.Unlock()
			if err != nil {
				breaker.failures++
				if breaker.state == cbHalfOpen || breaker.failures >= threshold {
					breaker.state = cbOpen
					breaker.openedAt = time.Now()
					breaker.failures = 0
				}
				return err
			}
			breaker.failures = 0
			breaker.state = cbClosed
			return nil
		}
	}
}
