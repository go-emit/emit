package emit

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// TypedTopic is a strongly-typed publish/subscribe channel for events of type E.
// Create with [NewTopic]. All methods are safe for concurrent use.
//
// Declare topics at package scope so they are accessible across packages
// without passing them through constructors:
//
//	var OrderPlaced = emit.NewTopic[OrderPlacedEvent](appBus, "order.placed")
type TypedTopic[E any] struct {
	name       string
	bus        *Bus
	mu         sync.RWMutex
	subs       []*sub[E]
	next       atomic.Uint64
	middleware []MiddlewareFunc[E]
	batchStops []func() // stop funcs registered by SubscribeBatch; nilled on unsubscribe
}

// item is what flows through an async subscription's channel.
// Exactly one of env (event) or drain (checkpoint) is active per item.
type item[E any] struct {
	env   envelope[E]  // valid when drain == nil
	drain chan struct{} // non-nil: Drain checkpoint — close when reached
}

// sub holds state for one active subscription.
type sub[E any] struct {
	id      uint64
	handler HandlerFunc[E] // may be middleware-wrapped
	cfg     subCfg
	// fired guards SubscribeOnce delivery. CAS false→true is the dispatch
	// "ticket"; exactly one concurrent Publish wins.
	fired atomic.Bool

	// Non-nil only for async subscriptions.
	ch       chan item[E]
	stopOnce sync.Once
	stopCh   chan struct{}
}

func (s *sub[E]) closeStop() {
	if s.stopCh != nil {
		s.stopOnce.Do(func() { close(s.stopCh) })
	}
}

// envelope wraps an event with its originating context for async delivery.
type envelope[E any] struct {
	ctx   context.Context
	event E
}

// subCfg holds per-subscription configuration.
type subCfg struct {
	once       bool
	async      bool
	bufferSize int
	timeout    time.Duration
	priority   int
	onError    func(error)
	filterFn   func(any) bool // set by WithFilter; stored as func(any) to keep subCfg non-generic
}

const defaultBufSize = 64

func defaultSubCfg() subCfg {
	return subCfg{bufferSize: defaultBufSize}
}

// NewTopic creates or retrieves the named topic on b.
//
// Two calls with the same name and event type return the same *TypedTopic[E].
// A call with the same name but a different event type panics at startup —
// this turns a wiring mistake into an immediate crash rather than a silent
// mismatch at runtime.
func NewTopic[E any](b *Bus, name string) *TypedTopic[E] {
	return getTopic[E](b, name)
}

// Use adds middleware to this topic. Each call to Subscribe (or SubscribeOnce)
// after Use applies the current middleware chain to the new handler; existing
// subscriptions are NOT retroactively wrapped.
//
// Middleware is applied in the order provided: mw[0] is outermost (runs first
// before the handler, last after). Returns t for fluent chaining:
//
//	orders := emit.NewTopic[Order](bus, "orders").
//	    Use(emit.LogMiddleware[Order](logFn)).
//	    Use(emit.RecoverMiddleware[Order](nil))
func (t *TypedTopic[E]) Use(mw ...MiddlewareFunc[E]) *TypedTopic[E] {
	t.mu.Lock()
	t.middleware = append(t.middleware, mw...)
	t.mu.Unlock()
	return t
}

// Publish dispatches event to all registered handlers.
//
// Dispatch order within a priority tier is registration order.
// Handlers with higher [WithPriority] values always run first.
//
// Synchronous handlers run in the calling goroutine before Publish returns.
// If any return an error, Publish collects all of them and returns a
// *[PublishError]. It does not short-circuit — all handlers always run.
//
// Asynchronous handlers (registered with [WithAsync]) receive event on a
// buffered channel. If the channel is full, the event is dropped:
// [Metrics.Dropped] is called and the handler's [WithErrorHandler] callback
// (if any) receives [ErrBufferFull]. Publish returns nil for async handlers
// regardless of delivery success.
//
// Returns [ErrBusClosed] after [Bus.Close].
func (t *TypedTopic[E]) Publish(ctx context.Context, event E) error {
	if t.bus.closed.Load() {
		return ErrBusClosed
	}

	t.bus.opts.metrics.Published(t.name)

	// Snapshot subscribers under RLock, then release before calling handlers.
	// Holding a lock during handler calls would deadlock if any handler calls
	// Subscribe or Publish on the same topic. Copying is O(n subs), which is
	// acceptable — production topics rarely have more than tens of subscribers.
	t.mu.RLock()
	subs := make([]*sub[E], len(t.subs))
	copy(subs, t.subs)
	t.mu.RUnlock()

	var (
		herrs    []HandlerError
		toRemove []uint64
	)

	for _, s := range subs {
		if s.cfg.once {
			// CAS is the only safe at-most-once guarantee under concurrent
			// Publish calls. A mutex check has a TOCTOU window.
			if !s.fired.CompareAndSwap(false, true) {
				continue
			}
			toRemove = append(toRemove, s.id)
		}

		if s.cfg.async {
			select {
			case s.ch <- item[E]{env: envelope[E]{ctx: ctx, event: event}}:
			default:
				// Buffer full: drop rather than block the publisher.
				t.bus.opts.metrics.Dropped(t.name)
				if s.cfg.onError != nil {
					s.cfg.onError(ErrBufferFull)
				}
			}
			continue
		}

		if err := t.invoke(ctx, s, event); err != nil {
			herrs = append(herrs, HandlerError{
				Topic:          t.name,
				SubscriptionID: s.id,
				Err:            err,
			})
		}
	}

	if len(toRemove) > 0 {
		t.removeByIDs(toRemove)
	}

	if len(herrs) > 0 {
		return &PublishError{Errors: herrs}
	}
	return nil
}

// invoke calls s.handler with optional panic recovery and per-handler timeout.
func (t *TypedTopic[E]) invoke(ctx context.Context, s *sub[E], event E) (err error) {
	if fn := t.bus.opts.onPanic; fn != nil {
		defer func() {
			if p := recover(); p != nil {
				fn(t.name, s.id, p)
				err = fmt.Errorf("%w: %v", ErrHandlerPanic, p)
			}
		}()
	}

	callCtx := ctx
	if s.cfg.timeout > 0 {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, s.cfg.timeout)
		defer cancel()
	}

	start := time.Now()
	err = s.handler(callCtx, event)
	t.bus.opts.metrics.Handled(t.name, time.Since(start), err)
	return err
}

// invokeAsync wraps invoke with unconditional panic recovery to protect the
// worker goroutine. A panic in an async handler without [WithRecover] would
// otherwise crash the goroutine. When [WithRecover] IS configured, invoke
// catches the panic first; invokeAsync's deferred recover sees nil and is a
// no-op — onPanic is never called twice.
func (t *TypedTopic[E]) invokeAsync(s *sub[E], env envelope[E]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			if fn := t.bus.opts.onPanic; fn != nil {
				fn(t.name, s.id, p)
			}
			err = fmt.Errorf("%w: %v", ErrHandlerPanic, p)
		}
	}()
	return t.invoke(env.ctx, s, env.event)
}

// Subscribe registers handler to receive events on this topic.
// Returns a *[Subscription]; call [Subscription.Unsubscribe] to deregister.
func (t *TypedTopic[E]) Subscribe(handler HandlerFunc[E], opts ...SubscribeOption) *Subscription {
	return t.addSub(handler, false, opts...)
}

// SubscribeOnce registers handler to receive exactly one event, then
// automatically deregisters. Concurrent Publish calls are safe: the CAS in
// Publish ensures the handler fires at most once.
func (t *TypedTopic[E]) SubscribeOnce(handler HandlerFunc[E], opts ...SubscribeOption) *Subscription {
	return t.addSub(handler, true, opts...)
}

func (t *TypedTopic[E]) addSub(handler HandlerFunc[E], once bool, opts ...SubscribeOption) *Subscription {
	cfg := defaultSubCfg()
	cfg.once = once
	for _, o := range opts {
		o(&cfg)
	}

	id := t.next.Add(1)
	s := &sub[E]{id: id, cfg: cfg}

	if cfg.async {
		sz := cfg.bufferSize
		if sz < 1 {
			sz = 1 // enforce minimum: an unbuffered async channel blocks the publisher
		}
		s.ch = make(chan item[E], sz)
		s.stopCh = make(chan struct{})
	}

	t.mu.Lock()
	// Apply the current middleware chain to the handler while holding the write
	// lock — this is atomic with the insertion, so a concurrent Use + Subscribe
	// can't race on t.middleware.
	s.handler = applyMiddleware(handler, t.middleware)
	// Wrap with filter AFTER middleware so the filter is outermost: a rejected
	// event skips all middleware overhead entirely.
	if cfg.filterFn != nil {
		filterFn := cfg.filterFn
		inner := s.handler
		s.handler = func(ctx context.Context, event E) error {
			if !filterFn(event) {
				return nil
			}
			return inner(ctx, event)
		}
	}

	pos := len(t.subs)
	for i, existing := range t.subs {
		if existing.cfg.priority < cfg.priority {
			pos = i
			break
		}
	}
	t.subs = slices.Insert(t.subs, pos, s)
	t.mu.Unlock()

	// Start the async worker AFTER the write lock is released and the sub is
	// visible to Publish. Events queued between insertion and goroutine start
	// are buffered in s.ch (buffer size ≥ 1 ensures no drops).
	if cfg.async {
		t.startWorker(s)
	}

	return &Subscription{unsub: func() { t.removeByIDs([]uint64{id}) }}
}

// applyMiddleware wraps h with mw in "onion" order: mw[0] is outermost.
func applyMiddleware[E any](h HandlerFunc[E], mw []MiddlewareFunc[E]) HandlerFunc[E] {
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return h
}

// startWorker launches the goroutine backing an async subscription.
// It processes items from s.ch in order. A drain item (item.drain != nil)
// is a checkpoint: closing the channel signals the Drain caller that all
// preceding events have been processed.
func (t *TypedTopic[E]) startWorker(s *sub[E]) {
	t.bus.wg.Add(1)
	go func() {
		defer t.bus.wg.Done()
		for {
			select {
			case it, ok := <-s.ch:
				if !ok {
					return
				}
				if it.drain != nil {
					close(it.drain) // Drain checkpoint reached
					continue
				}
				err := t.invokeAsync(s, it.env)
				if err != nil && s.cfg.onError != nil {
					s.cfg.onError(err)
				}
			case <-s.stopCh:
				// Graceful drain: process remaining buffered items before exit
				// so in-flight events are not silently discarded.
				for {
					select {
					case it := <-s.ch:
						if it.drain != nil {
							close(it.drain)
							continue
						}
						err := t.invokeAsync(s, it.env)
						if err != nil && s.cfg.onError != nil {
							s.cfg.onError(err)
						}
					default:
						return
					}
				}
			}
		}
	}()
}

// Drain waits until all events published before this call have been processed
// by every async handler on this topic, or until ctx is cancelled.
//
// For sync-only topics (no [WithAsync] subscriptions), Drain returns nil
// immediately.
//
// How it works: Drain enqueues a sentinel item in each async handler's buffer.
// When the handler's worker goroutine reaches the sentinel, all events queued
// before it have been processed. The sentinel is ordered with respect to ctx
// cancellation and subscription removal (if a subscription is being removed,
// it is treated as already drained).
//
// Use [Bus.WaitAsync] to drain all topics registered on a bus at once.
func (t *TypedTopic[E]) Drain(ctx context.Context) error {
	t.mu.RLock()
	asyncSubs := make([]*sub[E], 0, len(t.subs))
	for _, s := range t.subs {
		if s.ch != nil {
			asyncSubs = append(asyncSubs, s)
		}
	}
	t.mu.RUnlock()

	if len(asyncSubs) == 0 {
		return nil
	}

	// Enqueue a drain sentinel to every async sub. We pair each sentinel's
	// done channel with the sub's stopCh so the wait loop can bail immediately
	// if the worker exits before reaching the sentinel (a race that occurs when
	// Bus.Close fires concurrently with Drain).
	type drainEntry struct {
		stopCh <-chan struct{}
		done   chan struct{}
	}
	entries := make([]drainEntry, 0, len(asyncSubs))
	for _, s := range asyncSubs {
		done := make(chan struct{})
		select {
		case s.ch <- item[E]{drain: done}:
			entries = append(entries, drainEntry{s.stopCh, done})
		case <-s.stopCh:
			// Worker already stopping; it drains remaining events on its own.
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Wait for each worker to reach its sentinel — or exit, whichever comes first.
	for _, e := range entries {
		select {
		case <-e.done:
		case <-e.stopCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// drainAsync satisfies the internal asyncDrainer interface used by Bus.WaitAsync.
func (t *TypedTopic[E]) drainAsync(ctx context.Context) error {
	return t.Drain(ctx)
}

// removeByIDs removes subscriptions by ID and stops their async workers.
func (t *TypedTopic[E]) removeByIDs(ids []uint64) {
	set := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		set[id] = struct{}{}
	}

	t.mu.Lock()
	var toStop []*sub[E]
	n := 0
	for _, s := range t.subs {
		if _, remove := set[s.id]; remove {
			toStop = append(toStop, s)
		} else {
			t.subs[n] = s
			n++
		}
	}
	for i := n; i < len(t.subs); i++ {
		t.subs[i] = nil // allow GC
	}
	t.subs = t.subs[:n]
	t.mu.Unlock()

	// Stop workers AFTER removing from t.subs. Any Publish that starts after
	// this point won't see these subs, so no new events will be enqueued after
	// we close stopCh. Events already in the channel are drained by the worker.
	for _, s := range toStop {
		s.closeStop()
	}
}

// stopAsync signals all async workers to drain and exit. Called by Bus.Close.
func (t *TypedTopic[E]) stopAsync() {
	t.mu.RLock()
	asyncSubs := make([]*sub[E], 0, len(t.subs))
	for _, s := range t.subs {
		if s.stopCh != nil {
			asyncSubs = append(asyncSubs, s)
		}
	}
	batchStops := make([]func(), len(t.batchStops))
	copy(batchStops, t.batchStops)
	t.mu.RUnlock()

	for _, s := range asyncSubs {
		s.closeStop()
	}
	for _, stop := range batchStops {
		if stop != nil {
			stop()
		}
	}
}

// SubscribeBatch registers a handler that receives events in batches.
// The handler is called when either batchSize events have accumulated or
// flushInterval elapses since the first event in the current batch,
// whichever comes first.
//
// Batch processing is ideal for database write handlers where a single
// bulk INSERT is far cheaper than one INSERT per event:
//
//	orders.SubscribeBatch(func(ctx context.Context, batch []Order) error {
//	    return db.BulkInsert(ctx, batch)
//	}, 100, 500*time.Millisecond)
//
// Events that arrive when the internal buffer (4×batchSize) is full are
// dropped: [Metrics.Dropped] is called for each dropped event.
// The batch handler always receives a context.Background() — events in a
// batch originate from many different Publish calls.
//
// Call [Subscription.Unsubscribe] to stop the batch worker cleanly;
// any events buffered at that point are flushed before the goroutine exits.
func (t *TypedTopic[E]) SubscribeBatch(
	handler BatchHandlerFunc[E],
	batchSize int,
	flushInterval time.Duration,
) *Subscription {
	if batchSize < 1 {
		batchSize = 1
	}
	if flushInterval <= 0 {
		flushInterval = time.Second
	}

	bufSize := batchSize * 4
	ch := make(chan E, bufSize)

	var stopOnce sync.Once
	stopCh := make(chan struct{})
	closeStop := func() { stopOnce.Do(func() { close(stopCh) }) }

	// Register stop func so Bus.Close can shut this worker down.
	t.mu.Lock()
	idx := len(t.batchStops)
	t.batchStops = append(t.batchStops, closeStop)
	t.mu.Unlock()

	t.bus.wg.Add(1)
	go func() {
		defer t.bus.wg.Done()
		batch := make([]E, 0, batchSize)
		timer := time.NewTimer(flushInterval)
		defer timer.Stop()

		flush := func() {
			if len(batch) == 0 {
				return
			}
			_ = handler(context.Background(), batch)
			batch = batch[:0]
		}

		resetTimer := func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(flushInterval)
		}

		for {
			select {
			case e := <-ch:
				batch = append(batch, e)
				if len(batch) >= batchSize {
					flush()
					resetTimer()
				}
			case <-timer.C:
				flush()
				timer.Reset(flushInterval)
			case <-stopCh:
				// Drain remaining buffered events, then flush.
				for {
					select {
					case e := <-ch:
						batch = append(batch, e)
					default:
						flush()
						return
					}
				}
			}
		}
	}()

	// Feeder: a lightweight sync handler that enqueues events to the batch channel.
	feeder := t.Subscribe(func(_ context.Context, event E) error {
		select {
		case ch <- event:
		default:
			t.bus.opts.metrics.Dropped(t.name)
		}
		return nil
	})

	return &Subscription{
		unsub: func() {
			feeder.Unsubscribe()
			closeStop()
			// Nil out so stopAsync skips this entry.
			t.mu.Lock()
			if idx < len(t.batchStops) {
				t.batchStops[idx] = nil
			}
			t.mu.Unlock()
		},
	}
}

// Len returns the number of active subscriptions.
func (t *TypedTopic[E]) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.subs)
}

// Name returns the topic's registered name.
func (t *TypedTopic[E]) Name() string { return t.name }
