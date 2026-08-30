package emit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Bus coordinates typed event topics and provides shared lifecycle management.
// Create with [New]; always call [Bus.Close] when the bus is no longer needed
// to drain async handlers and release goroutines.
//
// A zero-value Bus is not valid; use [New].
type Bus struct {
	mu     sync.RWMutex
	topics map[string]any
	opts   busOpts
	closed atomic.Bool
	wg     sync.WaitGroup // tracks running async-handler goroutines
}

type busOpts struct {
	metrics Metrics
	onPanic func(topic string, subID uint64, recovered any)
}

// New returns a Bus configured by opts.
//
// Example with panic recovery and metrics:
//
//	bus := emit.New(
//	    emit.WithMetrics(myMetrics),
//	    emit.WithRecover(func(topic string, id uint64, p any) {
//	        slog.Error("handler panic", "topic", topic, "sub", id, "panic", p)
//	    }),
//	)
func New(opts ...Option) *Bus {
	b := &Bus{
		topics: make(map[string]any),
		opts:   busOpts{metrics: noopMetrics{}},
	}
	for _, o := range opts {
		o(&b.opts)
	}
	return b
}

// Close signals all async-handler goroutines to stop, drains their buffered
// events, then waits for them to exit before returning.
//
// After Close, Publish returns [ErrBusClosed]. Close is idempotent.
func (b *Bus) Close() {
	if !b.closed.CompareAndSwap(false, true) {
		return
	}

	// asyncStopper is satisfied by every *TypedTopic[E] that has async subs.
	// We define the interface locally to keep it unexported — callers never
	// need to know about it.
	type asyncStopper interface{ stopAsync() }

	b.mu.RLock()
	stoppers := make([]asyncStopper, 0, len(b.topics))
	for _, t := range b.topics {
		if s, ok := t.(asyncStopper); ok {
			stoppers = append(stoppers, s)
		}
	}
	b.mu.RUnlock()

	for _, s := range stoppers {
		s.stopAsync()
	}
	b.wg.Wait()
}

// IsClosed reports whether [Bus.Close] has been called.
func (b *Bus) IsClosed() bool { return b.closed.Load() }

// WaitAsync calls [TypedTopic.Drain] on every topic registered on this bus,
// waiting for all in-flight async invocations to finish without closing the bus.
// Handlers continue accepting new events after WaitAsync returns.
//
// Topics are drained sequentially in registration order; all async workers on
// each topic run in parallel with each other. If ctx is cancelled, WaitAsync
// returns ctx.Err() immediately.
//
// Typical uses:
//   - In tests: assert async side-effects after a Publish.
//   - In graceful shutdown: call WaitAsync before Close to let the last batch
//     of events complete while still accepting new ones until the last moment.
func (b *Bus) WaitAsync(ctx context.Context) error {
	// asyncDrainer is satisfied by every *TypedTopic[E].
	type asyncDrainer interface {
		drainAsync(context.Context) error
	}

	b.mu.RLock()
	drainers := make([]asyncDrainer, 0, len(b.topics))
	for _, t := range b.topics {
		if d, ok := t.(asyncDrainer); ok {
			drainers = append(drainers, d)
		}
	}
	b.mu.RUnlock()

	for _, d := range drainers {
		if err := d.drainAsync(ctx); err != nil {
			return err
		}
	}
	return nil
}

// getTopic is a package-level generic function because Go does not permit
// generic methods. It fetches or lazily creates the *TypedTopic[E] for name.
//
// Teaching note: The double-checked locking pattern below is safe in Go
// because sync.Mutex provides the memory barrier needed to make the write to
// b.topics visible to subsequent readers. We take an RLock first (fast path
// for the common case where the topic already exists) and only upgrade to a
// full Lock when we need to create a new entry, re-checking under the write
// lock to avoid a TOCTOU race.
func getTopic[E any](b *Bus, name string) *TypedTopic[E] {
	// Fast path: topic already registered.
	b.mu.RLock()
	existing, ok := b.topics[name]
	b.mu.RUnlock()

	if ok {
		t, ok := existing.(*TypedTopic[E])
		if !ok {
			panic(fmt.Sprintf("emit: topic %q already registered with a different event type", name))
		}
		return t
	}

	// Slow path: first registration. Upgrade to write lock.
	b.mu.Lock()
	defer b.mu.Unlock()

	// Re-check: another goroutine may have registered between our RUnlock and Lock.
	if existing, ok := b.topics[name]; ok {
		t, ok := existing.(*TypedTopic[E])
		if !ok {
			panic(fmt.Sprintf("emit: topic %q already registered with a different event type", name))
		}
		return t
	}

	t := &TypedTopic[E]{name: name, bus: b}
	b.topics[name] = t
	return t
}
