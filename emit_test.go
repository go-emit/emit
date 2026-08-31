package emit_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-emit/emit"
)

// --- helpers ----------------------------------------------------------------

func newBus(t *testing.T, opts ...emit.Option) *emit.Bus {
	t.Helper()
	b := emit.New(opts...)
	t.Cleanup(b.Close)
	return b
}

// --- basic publish/subscribe ------------------------------------------------

func TestPublishSubscribe(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[string](b, "greet")

	var got string
	topic.Subscribe(func(_ context.Context, s string) error {
		got = s
		return nil
	})

	if err := topic.Publish(context.Background(), "hello"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "hello" {
		t.Errorf("got %q, want %q", got, "hello")
	}
}

func TestMultipleSubscribers(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "multi")

	const nSubs = 5
	var count atomic.Int32
	for range nSubs {
		topic.Subscribe(func(_ context.Context, _ int) error {
			count.Add(1)
			return nil
		})
	}

	topic.Publish(context.Background(), 1)

	if got := count.Load(); got != nSubs {
		t.Errorf("got %d handler calls, want %d", got, nSubs)
	}
}

func TestNoSubscribers(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "empty")
	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("unexpected error with no subscribers: %v", err)
	}
}

// --- unsubscribe ------------------------------------------------------------

func TestUnsubscribe(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "unsub")

	var count atomic.Int32
	sub := topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	topic.Publish(context.Background(), 1)
	sub.Unsubscribe()
	topic.Publish(context.Background(), 2)
	topic.Publish(context.Background(), 3)

	if count.Load() != 1 {
		t.Errorf("handler called %d times after unsubscribe, want 1", count.Load())
	}
	if topic.Len() != 0 {
		t.Errorf("Len() = %d after unsubscribe, want 0", topic.Len())
	}
}

func TestUnsubscribeIdempotent(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "idempotent")
	sub := topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	// Must not panic on repeated calls.
	sub.Unsubscribe()
	sub.Unsubscribe()
	sub.Unsubscribe()
}

func TestNilSubscriptionUnsubscribe(t *testing.T) {
	var s *emit.Subscription
	s.Unsubscribe() // must not panic
}

// --- SubscribeOnce ----------------------------------------------------------

func TestSubscribeOnce(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "once")

	var count atomic.Int32
	topic.SubscribeOnce(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	for range 5 {
		topic.Publish(context.Background(), 0)
	}
	if count.Load() != 1 {
		t.Errorf("once handler called %d times, want exactly 1", count.Load())
	}
}

// TestSubscribeOnceConcurrent verifies at-most-once delivery under concurrent
// Publish calls — this is the tricky case that requires atomic CAS, not a mutex.
func TestSubscribeOnceConcurrent(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "once-concurrent")

	var count atomic.Int32
	topic.SubscribeOnce(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	const goroutines = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)
	start := make(chan struct{})
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			topic.Publish(context.Background(), 1)
		}()
	}
	close(start)
	wg.Wait()

	if n := count.Load(); n != 1 {
		t.Errorf("once handler fired %d times under concurrent publish, want exactly 1", n)
	}
}

// --- priority ---------------------------------------------------------------

func TestPriority(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "priority")

	var mu sync.Mutex
	var order []int

	record := func(p int) emit.HandlerFunc[int] {
		return func(_ context.Context, _ int) error {
			mu.Lock()
			order = append(order, p)
			mu.Unlock()
			return nil
		}
	}

	topic.Subscribe(record(1), emit.WithPriority(1))
	topic.Subscribe(record(3), emit.WithPriority(3))
	topic.Subscribe(record(2), emit.WithPriority(2))

	topic.Publish(context.Background(), 0)

	mu.Lock()
	defer mu.Unlock()
	want := []int{3, 2, 1}
	if len(order) != len(want) {
		t.Fatalf("got order %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("position %d: got priority %d, want %d", i, order[i], want[i])
		}
	}
}

// --- error handling ---------------------------------------------------------

func TestHandlerError(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "errs")

	sentinel := errors.New("handler failed")
	topic.Subscribe(func(_ context.Context, _ int) error { return sentinel })

	err := topic.Publish(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error from Publish, got nil")
	}

	var pe *emit.PublishError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *emit.PublishError, got %T: %v", err, err)
	}
	if len(pe.Errors) != 1 {
		t.Fatalf("expected 1 handler error, got %d", len(pe.Errors))
	}
	if !errors.Is(pe.Errors[0].Err, sentinel) {
		t.Errorf("expected sentinel in error chain, got %v", pe.Errors[0].Err)
	}
}

func TestAllHandlersRunOnError(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "all-run")

	var count atomic.Int32
	for range 3 {
		topic.Subscribe(func(_ context.Context, _ int) error {
			count.Add(1)
			return errors.New("oops")
		})
	}

	err := topic.Publish(context.Background(), 1)
	var pe *emit.PublishError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *emit.PublishError")
	}
	if len(pe.Errors) != 3 {
		t.Errorf("expected 3 errors (all handlers ran), got %d", len(pe.Errors))
	}
	if count.Load() != 3 {
		t.Errorf("expected 3 handler calls, got %d", count.Load())
	}
}

// --- timeout ----------------------------------------------------------------

func TestHandlerTimeout(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "timeout")

	topic.Subscribe(func(ctx context.Context, _ int) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	}, emit.WithTimeout(50*time.Millisecond))

	err := topic.Publish(context.Background(), 1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded in error chain, got %v", err)
	}
}

// --- panic recovery ---------------------------------------------------------

func TestPanicRecovery(t *testing.T) {
	var (
		mu        sync.Mutex
		recovered any
	)

	b := newBus(t, emit.WithRecover(func(_ string, _ uint64, p any) {
		mu.Lock()
		recovered = p
		mu.Unlock()
	}))
	topic := emit.NewTopic[int](b, "panic")
	topic.Subscribe(func(_ context.Context, _ int) error {
		panic("boom")
	})

	err := topic.Publish(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error from panicking handler")
	}
	if !errors.Is(err, emit.ErrHandlerPanic) {
		t.Errorf("expected ErrHandlerPanic in chain, got %v", err)
	}

	mu.Lock()
	if recovered == nil {
		t.Error("recover callback was not called")
	}
	mu.Unlock()
}

func TestPanicWithoutRecoverPropagates(t *testing.T) {
	b := newBus(t) // no WithRecover
	topic := emit.NewTopic[int](b, "panic-prop")
	topic.Subscribe(func(_ context.Context, _ int) error {
		panic("propagated")
	})

	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic to propagate to caller of Publish")
		}
	}()
	topic.Publish(context.Background(), 1)
}

// TestAsyncPanicWithoutRecoverDoesNotCrash verifies that a panicking async
// handler does not kill the worker goroutine even when WithRecover is not set.
// The panic must be converted to an ErrHandlerPanic error and delivered to the
// WithErrorHandler callback.
func TestAsyncPanicWithoutRecoverDoesNotCrash(t *testing.T) {
	b := emit.New() // intentionally no WithRecover
	topic := emit.NewTopic[int](b, "async-panic-no-recover")

	errCh := make(chan error, 1)
	topic.Subscribe(func(_ context.Context, _ int) error {
		panic("async boom")
	}, emit.WithAsync(4), emit.WithErrorHandler(func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}))

	topic.Publish(context.Background(), 1)

	select {
	case err := <-errCh:
		if !errors.Is(err, emit.ErrHandlerPanic) {
			t.Errorf("expected ErrHandlerPanic, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("timed out waiting for async panic error — worker may have crashed")
	}

	b.Close()
}

// --- async dispatch ---------------------------------------------------------

func TestAsyncSubscribe(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "async")

	var count atomic.Int32
	const total = 5
	done := make(chan struct{})

	topic.Subscribe(func(_ context.Context, _ int) error {
		if count.Add(1) == total {
			close(done)
		}
		return nil
	}, emit.WithAsync(16))

	for i := range total {
		topic.Publish(context.Background(), i)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("async handlers did not complete: received %d/%d", count.Load(), total)
	}

	b.Close() // waits for worker to drain
}

func TestAsyncBufferFullDrops(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "drop")

	var dropCount atomic.Int32
	stats := &emit.Stats{}

	b2 := emit.New(emit.WithMetrics(stats))
	topic2 := emit.NewTopic[int](b2, "drop2")

	block := make(chan struct{})
	topic2.Subscribe(func(_ context.Context, _ int) error {
		<-block // block indefinitely so the buffer fills
		return nil
	}, emit.WithAsync(1),
		emit.WithErrorHandler(func(err error) {
			if errors.Is(err, emit.ErrBufferFull) {
				dropCount.Add(1)
			}
		}),
	)

	// One event fills the buffer; the rest are dropped.
	for range 10 {
		topic2.Publish(context.Background(), 1)
	}
	close(block)
	b2.Close()

	if dropCount.Load() == 0 {
		t.Error("expected at least one dropped event")
	}
	_ = topic
	_ = b
	b.Close()
}

// --- bus lifecycle ----------------------------------------------------------

func TestBusClosed(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "closed")
	b.Close()

	if err := topic.Publish(context.Background(), 1); !errors.Is(err, emit.ErrBusClosed) {
		t.Errorf("expected ErrBusClosed after Close, got %v", err)
	}
	if !b.IsClosed() {
		t.Error("IsClosed() should return true after Close")
	}
}

func TestBusCloseIdempotent(t *testing.T) {
	b := emit.New()
	b.Close()
	b.Close() // must not panic or deadlock
}

func TestBusCloseWaitsForAsync(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "close-drain")

	const total = 20
	var count atomic.Int32
	topic.Subscribe(func(_ context.Context, _ int) error {
		time.Sleep(5 * time.Millisecond)
		count.Add(1)
		return nil
	}, emit.WithAsync(total))

	for range total {
		topic.Publish(context.Background(), 1)
	}

	b.Close() // must block until all 20 are processed

	if count.Load() != total {
		t.Errorf("Close returned before all async handlers completed: processed %d/%d", count.Load(), total)
	}
}

// --- type safety ------------------------------------------------------------

func TestTopicTypeMismatch(t *testing.T) {
	b := newBus(t)
	emit.NewTopic[int](b, "typed")

	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic on type mismatch, got none")
		}
	}()
	emit.NewTopic[string](b, "typed") // must panic
}

func TestTopicSameTypeSameBus(t *testing.T) {
	b := newBus(t)
	t1 := emit.NewTopic[int](b, "same")
	t2 := emit.NewTopic[int](b, "same")
	if t1 != t2 {
		t.Error("expected the same *TypedTopic instance for the same name+type")
	}
}

func TestTopicName(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "my.topic")
	if topic.Name() != "my.topic" {
		t.Errorf("Name() = %q, want %q", topic.Name(), "my.topic")
	}
}

// --- concurrency (run with -race) -------------------------------------------

func TestConcurrentPublishSubscribeUnsubscribe(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "race")

	const goroutines = 20
	var wg sync.WaitGroup
	wg.Add(goroutines * 3)

	// Publishers
	for range goroutines {
		go func() {
			defer wg.Done()
			for range 200 {
				topic.Publish(context.Background(), 1)
			}
		}()
	}

	// Subscribe-then-unsubscribe cycles
	for range goroutines {
		go func() {
			defer wg.Done()
			for range 200 {
				sub := topic.Subscribe(func(_ context.Context, _ int) error { return nil })
				sub.Unsubscribe()
			}
		}()
	}

	// Long-lived subscribers
	for range goroutines {
		go func() {
			defer wg.Done()
			subs := make([]*emit.Subscription, 5)
			for i := range subs {
				subs[i] = topic.Subscribe(func(_ context.Context, _ int) error { return nil })
			}
			for _, s := range subs {
				s.Unsubscribe()
			}
		}()
	}

	wg.Wait()
}

// --- middleware (Use) -------------------------------------------------------

func TestMiddlewareApplied(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "mw-basic")

	var order []string
	topic.Use(func(next emit.HandlerFunc[int]) emit.HandlerFunc[int] {
		return func(ctx context.Context, v int) error {
			order = append(order, "before")
			err := next(ctx, v)
			order = append(order, "after")
			return err
		}
	})

	topic.Subscribe(func(_ context.Context, _ int) error {
		order = append(order, "handler")
		return nil
	})

	topic.Publish(context.Background(), 1)

	want := []string{"before", "handler", "after"}
	if len(order) != len(want) {
		t.Fatalf("got order %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("position %d: got %q, want %q", i, order[i], want[i])
		}
	}
}

func TestMiddlewareOutermostFirst(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "mw-order")

	var order []string
	wrap := func(label string) emit.MiddlewareFunc[int] {
		return func(next emit.HandlerFunc[int]) emit.HandlerFunc[int] {
			return func(ctx context.Context, v int) error {
				order = append(order, label+"-in")
				err := next(ctx, v)
				order = append(order, label+"-out")
				return err
			}
		}
	}

	topic.Use(wrap("A"), wrap("B"))
	topic.Subscribe(func(_ context.Context, _ int) error {
		order = append(order, "H")
		return nil
	})

	topic.Publish(context.Background(), 0)

	// A is outermost: A-in → B-in → H → B-out → A-out
	want := []string{"A-in", "B-in", "H", "B-out", "A-out"}
	if len(order) != len(want) {
		t.Fatalf("got %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("[%d] got %q, want %q", i, order[i], want[i])
		}
	}
}

func TestMiddlewareNotRetroactive(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "mw-noretro")

	var mwCalled atomic.Int32
	mw := func(next emit.HandlerFunc[int]) emit.HandlerFunc[int] {
		return func(ctx context.Context, v int) error {
			mwCalled.Add(1)
			return next(ctx, v)
		}
	}

	// Subscribe BEFORE Use — must not get the middleware.
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })
	topic.Use(mw)
	// Subscribe AFTER Use — must get the middleware.
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	topic.Publish(context.Background(), 1)

	if mwCalled.Load() != 1 {
		t.Errorf("middleware called %d times, want 1 (only post-Use subscriber)", mwCalled.Load())
	}
}

func TestMiddlewareUseFluentChain(t *testing.T) {
	b := newBus(t)
	// Use returns *TypedTopic so callers can chain Use+Subscribe.
	var called atomic.Int32
	emit.NewTopic[int](b, "mw-fluent").
		Use(func(next emit.HandlerFunc[int]) emit.HandlerFunc[int] {
			return func(ctx context.Context, v int) error { return next(ctx, v) }
		}).
		Subscribe(func(_ context.Context, _ int) error {
			called.Add(1)
			return nil
		})
	emit.NewTopic[int](b, "mw-fluent").Publish(context.Background(), 1)
	if called.Load() != 1 {
		t.Error("handler not called via fluent chain")
	}
	b.Close()
}

// --- Drain ------------------------------------------------------------------

func TestDrainSyncTopicIsNoop(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "drain-sync")
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := topic.Drain(ctx); err != nil {
		t.Errorf("Drain on sync topic: %v", err)
	}
}

func TestDrainWaitsForAsyncBacklog(t *testing.T) {
	b := emit.New()
	defer b.Close()
	topic := emit.NewTopic[int](b, "drain-async")

	const total = 20
	var count atomic.Int32

	topic.Subscribe(func(_ context.Context, _ int) error {
		time.Sleep(2 * time.Millisecond)
		count.Add(1)
		return nil
	}, emit.WithAsync(total))

	for range total {
		topic.Publish(context.Background(), 1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := topic.Drain(ctx); err != nil {
		t.Fatalf("Drain returned error: %v", err)
	}

	if count.Load() != total {
		t.Errorf("after Drain: %d/%d events processed", count.Load(), total)
	}
}

func TestDrainContextCancelled(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "drain-cancel")

	block := make(chan struct{})

	topic.Subscribe(func(_ context.Context, _ int) error {
		<-block
		return nil
	}, emit.WithAsync(4))

	topic.Publish(context.Background(), 1)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := topic.Drain(ctx)

	// Unblock the handler BEFORE Bus.Close; otherwise Close deadlocks because
	// the worker goroutine is stuck inside the handler.
	close(block)
	b.Close()

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded, got %v", err)
	}
}

// --- Bus.WaitAsync ----------------------------------------------------------

func TestBusWaitAsync(t *testing.T) {
	b := emit.New()

	t1 := emit.NewTopic[int](b, "wait-1")
	t2 := emit.NewTopic[int](b, "wait-2")

	var c1, c2 atomic.Int32

	t1.Subscribe(func(_ context.Context, _ int) error {
		time.Sleep(5 * time.Millisecond)
		c1.Add(1)
		return nil
	}, emit.WithAsync(8))

	t2.Subscribe(func(_ context.Context, _ int) error {
		time.Sleep(5 * time.Millisecond)
		c2.Add(1)
		return nil
	}, emit.WithAsync(8))

	for range 5 {
		t1.Publish(context.Background(), 1)
		t2.Publish(context.Background(), 2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := b.WaitAsync(ctx); err != nil {
		t.Fatalf("WaitAsync: %v", err)
	}

	if c1.Load() != 5 || c2.Load() != 5 {
		t.Errorf("after WaitAsync: topic1=%d topic2=%d, want 5 each", c1.Load(), c2.Load())
	}

	b.Close()
}

func TestBusWaitAsyncDoesNotClose(t *testing.T) {
	b := emit.New()
	defer b.Close()
	topic := emit.NewTopic[int](b, "wait-nocl")

	var count atomic.Int32
	topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	}, emit.WithAsync(8))

	topic.Publish(context.Background(), 1)
	b.WaitAsync(context.Background())

	// Bus is NOT closed; subsequent publishes must succeed.
	if err := topic.Publish(context.Background(), 2); err != nil {
		t.Errorf("publish after WaitAsync: %v", err)
	}
	b.WaitAsync(context.Background())

	if count.Load() != 2 {
		t.Errorf("got %d, want 2", count.Load())
	}
}

// --- built-in middleware ----------------------------------------------------

func TestLogMiddleware(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "log-mw")

	var logged []int
	topic.Use(emit.LogMiddleware[int](func(_ context.Context, v int, err error) {
		if err == nil {
			logged = append(logged, v)
		}
	}))
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	topic.Publish(context.Background(), 10)
	topic.Publish(context.Background(), 20)

	if len(logged) != 2 || logged[0] != 10 || logged[1] != 20 {
		t.Errorf("logged = %v, want [10 20]", logged)
	}
}

func TestRecoverMiddleware(t *testing.T) {
	b := newBus(t) // no WithRecover on bus
	topic := emit.NewTopic[int](b, "recover-mw")

	var gotPanic any
	topic.Use(emit.RecoverMiddleware[int](func(_ int, p any) error {
		gotPanic = p
		return errors.New("recovered")
	}))
	topic.Subscribe(func(_ context.Context, _ int) error {
		panic("oops")
	})

	err := topic.Publish(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error")
	}
	if gotPanic == nil {
		t.Error("recover callback not invoked")
	}
}

func TestRecoverMiddlewareNilCallback(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "recover-nil")

	topic.Use(emit.RecoverMiddleware[int](nil))
	topic.Subscribe(func(_ context.Context, _ int) error {
		panic("oops")
	})

	err := topic.Publish(context.Background(), 1)
	if !errors.Is(err, emit.ErrHandlerPanic) {
		t.Errorf("expected ErrHandlerPanic, got %v", err)
	}
}

func TestRetryMiddlewareSucceedsOnRetry(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "retry-mw")

	var attempts atomic.Int32
	topic.Use(emit.RetryMiddleware[int](3, 0))
	topic.Subscribe(func(_ context.Context, _ int) error {
		n := attempts.Add(1)
		if n < 3 {
			return errors.New("not yet")
		}
		return nil
	})

	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if attempts.Load() != 3 {
		t.Errorf("attempts = %d, want 3", attempts.Load())
	}
}

func TestRetryMiddlewareExhausted(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "retry-exhaust")

	var attempts atomic.Int32
	topic.Use(emit.RetryMiddleware[int](3, 0))
	topic.Subscribe(func(_ context.Context, _ int) error {
		attempts.Add(1)
		return errors.New("always fail")
	})

	err := topic.Publish(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error after exhausted retries")
	}
	if attempts.Load() != 3 {
		t.Errorf("attempts = %d, want 3", attempts.Load())
	}
}

func TestRetryMiddlewareRespectsContext(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "retry-ctx")

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	topic.Use(emit.RetryMiddleware[int](5, 100*time.Millisecond))
	topic.Subscribe(func(_ context.Context, _ int) error {
		return errors.New("fail")
	})

	err := topic.Publish(ctx, 1)
	// Either the handler fails before the first sleep or we see context.Canceled.
	if err == nil {
		t.Fatal("expected error")
	}
}

// --- SubscribeBatch ---------------------------------------------------------

func TestSubscribeBatchFlushOnSize(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "batch-size")

	received := make(chan []int, 4)
	topic.SubscribeBatch(func(_ context.Context, batch []int) error {
		cp := make([]int, len(batch))
		copy(cp, batch)
		received <- cp
		return nil
	}, 3, time.Second)

	for i := range 6 {
		topic.Publish(context.Background(), i)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var total int
	for total < 6 {
		select {
		case batch := <-received:
			total += len(batch)
		case <-ctx.Done():
			t.Fatalf("timed out; only received %d/6 events", total)
		}
	}
	b.Close()
}

func TestSubscribeBatchFlushOnTimer(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "batch-timer")

	received := make(chan []int, 2)
	topic.SubscribeBatch(func(_ context.Context, batch []int) error {
		cp := make([]int, len(batch))
		copy(cp, batch)
		received <- cp
		return nil
	}, 100, 50*time.Millisecond) // large batch size — flush must fire via timer

	topic.Publish(context.Background(), 1)
	topic.Publish(context.Background(), 2)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	select {
	case batch := <-received:
		if len(batch) != 2 {
			t.Errorf("batch len = %d, want 2", len(batch))
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for timer-triggered flush")
	}
	b.Close()
}

func TestSubscribeBatchUnsubscribeFlushesPending(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "batch-unsub")

	var flushed atomic.Int32
	sub := topic.SubscribeBatch(func(_ context.Context, batch []int) error {
		flushed.Add(int32(len(batch)))
		return nil
	}, 100, time.Second) // large size + long interval; flush only on unsubscribe

	topic.Publish(context.Background(), 1)
	topic.Publish(context.Background(), 2)

	sub.Unsubscribe()
	b.Close()

	if flushed.Load() != 2 {
		t.Errorf("flushed %d events on unsubscribe, want 2", flushed.Load())
	}
}

func TestSubscribeBatchBusCloseFlushes(t *testing.T) {
	b := emit.New()
	topic := emit.NewTopic[int](b, "batch-close")

	var flushed atomic.Int32
	topic.SubscribeBatch(func(_ context.Context, batch []int) error {
		flushed.Add(int32(len(batch)))
		return nil
	}, 100, time.Second)

	topic.Publish(context.Background(), 1)
	topic.Publish(context.Background(), 2)
	topic.Publish(context.Background(), 3)

	b.Close() // must flush pending batch before returning

	if flushed.Load() != 3 {
		t.Errorf("flushed %d events on Close, want 3", flushed.Load())
	}
}

// --- FilterMiddleware -------------------------------------------------------

func TestFilterMiddlewareSkips(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "filter-mw")

	var count atomic.Int32
	topic.Use(emit.FilterMiddleware[int](func(v int) bool { return v > 0 }))
	topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	topic.Publish(context.Background(), -1) // filtered
	topic.Publish(context.Background(), 0)  // filtered
	topic.Publish(context.Background(), 1)  // passes

	if count.Load() != 1 {
		t.Errorf("handler called %d times, want 1", count.Load())
	}
}

// --- WithFilter -------------------------------------------------------------

func TestWithFilterPerSubscription(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "with-filter")

	var countA, countB atomic.Int32

	// A only sees positive values.
	topic.Subscribe(func(_ context.Context, _ int) error {
		countA.Add(1)
		return nil
	}, emit.WithFilter(func(v int) bool { return v > 0 }))

	// B sees everything.
	topic.Subscribe(func(_ context.Context, _ int) error {
		countB.Add(1)
		return nil
	})

	topic.Publish(context.Background(), -1)
	topic.Publish(context.Background(), 1)

	if countA.Load() != 1 {
		t.Errorf("filtered subscriber: got %d calls, want 1", countA.Load())
	}
	if countB.Load() != 2 {
		t.Errorf("unfiltered subscriber: got %d calls, want 2", countB.Load())
	}
}

// --- DeadLetterMiddleware ---------------------------------------------------

func TestDeadLetterMiddleware(t *testing.T) {
	b := newBus(t)
	orders := emit.NewTopic[int](b, "dlq-orders")
	dlq := emit.NewTopic[emit.DeadLetter[int]](b, "dlq-orders.dlq")

	var dlqEvents []emit.DeadLetter[int]
	dlq.Subscribe(func(_ context.Context, d emit.DeadLetter[int]) error {
		dlqEvents = append(dlqEvents, d)
		return nil
	})

	orders.Use(emit.DeadLetterMiddleware[int](dlq))
	orders.Subscribe(func(_ context.Context, _ int) error {
		return errors.New("always fail")
	})

	orders.Publish(context.Background(), 42)

	if len(dlqEvents) != 1 {
		t.Fatalf("dlq received %d events, want 1", len(dlqEvents))
	}
	if dlqEvents[0].Event != 42 {
		t.Errorf("dlq event = %d, want 42", dlqEvents[0].Event)
	}
	if dlqEvents[0].Err == nil {
		t.Error("dlq error should be non-nil")
	}
}

func TestDeadLetterMiddlewareNoFireOnSuccess(t *testing.T) {
	b := newBus(t)
	orders := emit.NewTopic[int](b, "dlq-ok")
	dlq := emit.NewTopic[emit.DeadLetter[int]](b, "dlq-ok.dlq")

	var dlqCount atomic.Int32
	dlq.Subscribe(func(_ context.Context, _ emit.DeadLetter[int]) error {
		dlqCount.Add(1)
		return nil
	})

	orders.Use(emit.DeadLetterMiddleware[int](dlq))
	orders.Subscribe(func(_ context.Context, _ int) error { return nil })

	orders.Publish(context.Background(), 1)

	if dlqCount.Load() != 0 {
		t.Errorf("dlq should not fire on success, got %d", dlqCount.Load())
	}
}

// --- ThrottleMiddleware -----------------------------------------------------

func TestThrottleMiddlewareAllowsBurst(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "throttle-burst")

	var count atomic.Int32
	topic.Use(emit.ThrottleMiddleware[int](10, 5)) // burst of 5
	topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	// First 5 should pass (burst), rest throttled.
	for range 10 {
		topic.Publish(context.Background(), 1)
	}

	if count.Load() > 5 {
		t.Errorf("expected at most 5 (burst), got %d", count.Load())
	}
	if count.Load() == 0 {
		t.Error("expected at least some events to pass")
	}
}

func TestThrottleMiddlewareReturnsErrThrottled(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "throttle-err")

	topic.Use(emit.ThrottleMiddleware[int](1, 1))
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	topic.Publish(context.Background(), 1) // consumes the one token

	// Next publish should be throttled.
	err := topic.Publish(context.Background(), 2)
	if !errors.Is(err, emit.ErrThrottled) {
		t.Errorf("expected ErrThrottled, got %v", err)
	}
}

// --- DedupeMiddleware -------------------------------------------------------

func TestDedupeMiddlewareDropsDuplicates(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[string](b, "dedupe")

	var count atomic.Int32
	topic.Use(emit.DedupeMiddleware[string](
		func(s string) string { return s },
		time.Second,
	))
	topic.Subscribe(func(_ context.Context, _ string) error {
		count.Add(1)
		return nil
	})

	topic.Publish(context.Background(), "order-1")
	topic.Publish(context.Background(), "order-1") // duplicate
	topic.Publish(context.Background(), "order-2") // different key

	if count.Load() != 2 {
		t.Errorf("got %d calls, want 2 (order-1 once + order-2)", count.Load())
	}
}

func TestDedupeMiddlewareAllowsAfterWindow(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[string](b, "dedupe-window")

	var count atomic.Int32
	topic.Use(emit.DedupeMiddleware[string](
		func(s string) string { return s },
		10*time.Millisecond,
	))
	topic.Subscribe(func(_ context.Context, _ string) error {
		count.Add(1)
		return nil
	})

	topic.Publish(context.Background(), "x")
	time.Sleep(20 * time.Millisecond) // window expired
	topic.Publish(context.Background(), "x") // should pass again

	if count.Load() != 2 {
		t.Errorf("got %d calls, want 2 (both after window expiry)", count.Load())
	}
}

// --- CircuitBreakerMiddleware -----------------------------------------------

func TestCircuitBreakerOpensAfterThreshold(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "cb-open")

	topic.Use(emit.CircuitBreakerMiddleware[int](3, time.Hour))
	topic.Subscribe(func(_ context.Context, _ int) error {
		return errors.New("fail")
	})

	// First 3 failures open the circuit.
	for range 3 {
		topic.Publish(context.Background(), 1)
	}

	// Circuit is now open — must return ErrCircuitOpen.
	err := topic.Publish(context.Background(), 1)
	if !errors.Is(err, emit.ErrCircuitOpen) {
		t.Errorf("expected ErrCircuitOpen after threshold, got %v", err)
	}
}

func TestCircuitBreakerClosesOnSuccess(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "cb-close")

	var shouldFail atomic.Bool
	shouldFail.Store(true)

	topic.Use(emit.CircuitBreakerMiddleware[int](2, 10*time.Millisecond))
	topic.Subscribe(func(_ context.Context, _ int) error {
		if shouldFail.Load() {
			return errors.New("fail")
		}
		return nil
	})

	// Open the circuit.
	topic.Publish(context.Background(), 1)
	topic.Publish(context.Background(), 1)

	// Wait for timeout, then let the probe succeed.
	time.Sleep(20 * time.Millisecond)
	shouldFail.Store(false)

	// Probe should close the circuit.
	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("probe should succeed, got %v", err)
	}

	// Circuit closed — normal publish must succeed.
	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("after close: %v", err)
	}
}

// --- metrics ----------------------------------------------------------------

func TestStats(t *testing.T) {
	stats := &emit.Stats{}
	b := emit.New(emit.WithMetrics(stats))
	defer b.Close()

	topic := emit.NewTopic[int](b, "stats")
	sentinel := errors.New("stat error")
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })
	topic.Subscribe(func(_ context.Context, _ int) error { return sentinel })

	topic.Publish(context.Background(), 1)
	topic.Publish(context.Background(), 2)

	snap := stats.Snapshot()
	if snap.Published != 2 {
		t.Errorf("Published = %d, want 2", snap.Published)
	}
	if snap.Handled != 4 { // 2 handlers × 2 publishes
		t.Errorf("Handled = %d, want 4", snap.Handled)
	}
	if snap.Errors != 2 { // error handler × 2 publishes
		t.Errorf("Errors = %d, want 2", snap.Errors)
	}
	ts := snap.ByTopic["stats"]
	if ts.Published != 2 {
		t.Errorf("ByTopic[stats].Published = %d, want 2", ts.Published)
	}
}

// --- TimeoutMiddleware ------------------------------------------------------

func TestTimeoutMiddlewareFiresDeadline(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "timeout-mw")

	topic.Use(emit.TimeoutMiddleware[int](20 * time.Millisecond))
	topic.Subscribe(func(ctx context.Context, _ int) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return nil
		}
	})

	err := topic.Publish(context.Background(), 1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded, got %v", err)
	}
}

func TestTimeoutMiddlewarePassesFastHandler(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "timeout-fast")

	topic.Use(emit.TimeoutMiddleware[int](100 * time.Millisecond))
	topic.Subscribe(func(_ context.Context, _ int) error { return nil })

	if err := topic.Publish(context.Background(), 1); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

// --- SamplingMiddleware -----------------------------------------------------

func TestSamplingMiddlewareDropsAllAtRate0(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "sample-zero")

	var count atomic.Int32
	topic.Use(emit.SamplingMiddleware[int](0.0))
	topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	for range 20 {
		topic.Publish(context.Background(), 1)
	}

	if count.Load() != 0 {
		t.Errorf("rate=0 must drop all events, got %d calls", count.Load())
	}
}

func TestSamplingMiddlewarePassesAllAtRate1(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "sample-all")

	var count atomic.Int32
	topic.Use(emit.SamplingMiddleware[int](1.0))
	topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})

	const n = 20
	for range n {
		topic.Publish(context.Background(), 1)
	}

	if count.Load() != n {
		t.Errorf("rate=1 must pass all events, got %d/%d", count.Load(), n)
	}
}

// --- CorrelationMiddleware --------------------------------------------------

func TestCorrelationMiddlewareInjectsID(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "corr-inject")

	var got string
	topic.Use(emit.CorrelationMiddleware[int]())
	topic.Subscribe(func(ctx context.Context, _ int) error {
		got = emit.CorrelationID(ctx)
		return nil
	})

	topic.Publish(context.Background(), 1)

	if got == "" {
		t.Error("CorrelationMiddleware did not inject a correlation ID")
	}
}

func TestCorrelationMiddlewarePreservesExisting(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "corr-preserve")

	want := "trace-abc-123"
	var got string
	topic.Use(emit.CorrelationMiddleware[int]())
	topic.Subscribe(func(ctx context.Context, _ int) error {
		got = emit.CorrelationID(ctx)
		return nil
	})

	ctx := emit.WithCorrelationID(context.Background(), want)
	topic.Publish(ctx, 1)

	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestCorrelationIDEmptyOnBareContext(t *testing.T) {
	if id := emit.CorrelationID(context.Background()); id != "" {
		t.Errorf("expected empty ID on bare context, got %q", id)
	}
}

// --- EventStore -------------------------------------------------------------

func TestEventStoreRecordsEvents(t *testing.T) {
	b := newBus(t)
	topic := emit.NewTopic[int](b, "store-record")

	store := emit.NewEventStore[int](0)
	topic.Subscribe(store.Handler())

	for i := range 5 {
		topic.Publish(context.Background(), i)
	}

	if store.Len() != 5 {
		t.Fatalf("Len() = %d, want 5", store.Len())
	}
	events := store.Events()
	for i, v := range events {
		if v != i {
			t.Errorf("events[%d] = %d, want %d", i, v, i)
		}
	}
}

func TestEventStoreReplay(t *testing.T) {
	b := newBus(t)
	src := emit.NewTopic[int](b, "store-src")
	dst := emit.NewTopic[int](b, "store-dst")

	store := emit.NewEventStore[int](0)
	src.Subscribe(store.Handler())

	for i := range 5 {
		src.Publish(context.Background(), i)
	}

	var replayed []int
	dst.Subscribe(func(_ context.Context, v int) error {
		replayed = append(replayed, v)
		return nil
	})

	if err := store.Replay(context.Background(), dst); err != nil {
		t.Fatalf("Replay: %v", err)
	}

	if len(replayed) != 5 {
		t.Fatalf("replayed %d events, want 5", len(replayed))
	}
	for i, v := range replayed {
		if v != i {
			t.Errorf("replayed[%d] = %d, want %d", i, v, i)
		}
	}
}

func TestEventStoreCapacityEvictsOldest(t *testing.T) {
	store := emit.NewEventStore[int](3)
	h := store.Handler()
	for i := range 5 {
		h(context.Background(), i)
	}

	events := store.Events()
	if len(events) != 3 {
		t.Fatalf("len = %d, want 3", len(events))
	}
	// 0 and 1 evicted; should keep 2, 3, 4.
	if events[0] != 2 || events[1] != 3 || events[2] != 4 {
		t.Errorf("events = %v, want [2 3 4]", events)
	}
}

func TestEventStoreClear(t *testing.T) {
	store := emit.NewEventStore[int](0)
	h := store.Handler()
	h(context.Background(), 1)
	h(context.Background(), 2)
	store.Clear()

	if store.Len() != 0 {
		t.Errorf("after Clear, Len() = %d, want 0", store.Len())
	}
}
