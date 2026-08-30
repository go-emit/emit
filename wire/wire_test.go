package wire_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-emit/emit"
	"github.com/go-emit/emit/wire"
)

func TestNewTopicAndWire(t *testing.T) {
	app := wire.New()
	defer app.Close()

	orders := wire.NewTopic[int](app, "orders")

	var count atomic.Int32
	app.Wire(func(_ *emit.Bus) []*emit.Subscription {
		return []*emit.Subscription{
			orders.Subscribe(func(_ context.Context, _ int) error {
				count.Add(1)
				return nil
			}),
		}
	})

	orders.Publish(context.Background(), 1)
	orders.Publish(context.Background(), 2)

	if count.Load() != 2 {
		t.Errorf("got %d, want 2", count.Load())
	}
}

func TestAppCloseUnsubscribes(t *testing.T) {
	app := wire.New()
	topic := wire.NewTopic[int](app, "close-unsub")

	var count atomic.Int32
	app.Wire(func(_ *emit.Bus) []*emit.Subscription {
		return []*emit.Subscription{
			topic.Subscribe(func(_ context.Context, _ int) error {
				count.Add(1)
				return nil
			}),
		}
	})

	topic.Publish(context.Background(), 1)
	app.Close()
	// After Close, bus is closed; Publish returns ErrBusClosed.
	if err := topic.Publish(context.Background(), 2); !errors.Is(err, emit.ErrBusClosed) {
		t.Errorf("expected ErrBusClosed after Close, got %v", err)
	}

	if count.Load() != 1 {
		t.Errorf("handler called %d times, want 1", count.Load())
	}
}

func TestAppCloseIdempotent(t *testing.T) {
	app := wire.New()
	app.Close()
	app.Close() // must not panic
}

func TestTrack(t *testing.T) {
	app := wire.New()
	topic := wire.NewTopic[int](app, "track")

	var count atomic.Int32
	sub := topic.Subscribe(func(_ context.Context, _ int) error {
		count.Add(1)
		return nil
	})
	app.Track(sub)

	topic.Publish(context.Background(), 1)
	app.Close()
	// After Close the subscription was unsubscribed; bus is also closed.
	if count.Load() != 1 {
		t.Errorf("got %d calls, want 1", count.Load())
	}
}

func TestWaitAsync(t *testing.T) {
	app := wire.New()
	topic := wire.NewTopic[int](app, "wait")

	const total = 10
	var count atomic.Int32

	app.Wire(func(_ *emit.Bus) []*emit.Subscription {
		return []*emit.Subscription{
			topic.Subscribe(func(_ context.Context, _ int) error {
				time.Sleep(5 * time.Millisecond)
				count.Add(1)
				return nil
			}, emit.WithAsync(total)),
		}
	})

	for range total {
		topic.Publish(context.Background(), 1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := app.WaitAsync(ctx); err != nil {
		t.Fatalf("WaitAsync failed: %v", err)
	}

	if count.Load() != total {
		t.Errorf("after WaitAsync: %d/%d events processed", count.Load(), total)
	}

	app.Close()
}

func TestWireFluent(t *testing.T) {
	app := wire.New()
	defer app.Close()

	calls := make([]string, 0, 2)
	topic := wire.NewTopic[string](app, "fluent")

	app.
		Wire(func(_ *emit.Bus) []*emit.Subscription {
			return []*emit.Subscription{
				topic.Subscribe(func(_ context.Context, s string) error {
					calls = append(calls, "A:"+s)
					return nil
				}),
			}
		}).
		Wire(func(_ *emit.Bus) []*emit.Subscription {
			return []*emit.Subscription{
				topic.Subscribe(func(_ context.Context, s string) error {
					calls = append(calls, "B:"+s)
					return nil
				}),
			}
		})

	topic.Publish(context.Background(), "x")

	if len(calls) != 2 {
		t.Errorf("got %d calls, want 2: %v", len(calls), calls)
	}
}
