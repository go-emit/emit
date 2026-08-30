package emit_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/go-emit/emit"
)

// Example demonstrates a basic publish/subscribe flow.
func Example() {
	bus := emit.New()
	defer bus.Close()

	type OrderPlaced struct {
		ID    string
		Total float64
	}

	orders := emit.NewTopic[OrderPlaced](bus, "order.placed")

	sub := orders.Subscribe(func(_ context.Context, e OrderPlaced) error {
		fmt.Printf("order %s: $%.2f\n", e.ID, e.Total)
		return nil
	})
	defer sub.Unsubscribe()

	orders.Publish(context.Background(), OrderPlaced{ID: "ord-1", Total: 29.99})
	orders.Publish(context.Background(), OrderPlaced{ID: "ord-2", Total: 59.99})

	// Output:
	// order ord-1: $29.99
	// order ord-2: $59.99
}

// ExampleTypedTopic_SubscribeOnce shows how to act on the first event only.
func ExampleTypedTopic_SubscribeOnce() {
	bus := emit.New()
	defer bus.Close()

	type UserRegistered struct{ Email string }
	users := emit.NewTopic[UserRegistered](bus, "user.registered")

	users.SubscribeOnce(func(_ context.Context, e UserRegistered) error {
		fmt.Printf("first user: %s\n", e.Email)
		return nil
	})

	users.Publish(context.Background(), UserRegistered{Email: "alice@example.com"})
	users.Publish(context.Background(), UserRegistered{Email: "bob@example.com"})
	users.Publish(context.Background(), UserRegistered{Email: "carol@example.com"})

	// Output:
	// first user: alice@example.com
}

// ExampleTypedTopic_Subscribe_priority shows high-priority audit running before
// downstream processing.
func ExampleTypedTopic_Subscribe_priority() {
	bus := emit.New()
	defer bus.Close()

	type PaymentReceived struct{ Amount float64 }
	payments := emit.NewTopic[PaymentReceived](bus, "payment.received")

	// Audit log runs first (priority 10).
	payments.Subscribe(func(_ context.Context, e PaymentReceived) error {
		fmt.Printf("audit: payment of $%.2f recorded\n", e.Amount)
		return nil
	}, emit.WithPriority(10))

	// Normal processing runs after (priority 0, the default).
	payments.Subscribe(func(_ context.Context, e PaymentReceived) error {
		fmt.Printf("process: fulfilling order for $%.2f\n", e.Amount)
		return nil
	})

	payments.Publish(context.Background(), PaymentReceived{Amount: 49.99})

	// Output:
	// audit: payment of $49.99 recorded
	// process: fulfilling order for $49.99
}

// ExampleTypedTopic_Use shows composing middleware on a topic.
func ExampleTypedTopic_Use() {
	bus := emit.New()
	defer bus.Close()

	type Event struct{ Value int }

	topic := emit.NewTopic[Event](bus, "middleware-example")

	// LogMiddleware is outermost (first arg): it logs the FINAL outcome after
	// RetryMiddleware (inner) has exhausted its attempts.
	topic.Use(
		emit.LogMiddleware[Event](func(_ context.Context, e Event, err error) {
			if err != nil {
				fmt.Printf("event %d permanently failed: %v\n", e.Value, err)
			}
		}),
		emit.RetryMiddleware[Event](3, 0),
	)

	var calls int
	topic.Subscribe(func(_ context.Context, e Event) error {
		calls++
		if calls < 2 {
			return errors.New("transient error")
		}
		fmt.Printf("event %d processed on attempt %d\n", e.Value, calls)
		return nil
	})

	topic.Publish(context.Background(), Event{Value: 42})

	// Output:
	// event 42 processed on attempt 2
}

// ExampleTypedTopic_Drain shows waiting for async handlers to finish before
// inspecting side-effects in a test.
func ExampleTypedTopic_Drain() {
	bus := emit.New()
	defer bus.Close()

	type Job struct{ ID int }
	jobs := emit.NewTopic[Job](bus, "drain-example")

	var processed []int
	var mu sync.Mutex

	jobs.Subscribe(func(_ context.Context, j Job) error {
		mu.Lock()
		processed = append(processed, j.ID)
		mu.Unlock()
		return nil
	}, emit.WithAsync(8))

	jobs.Publish(context.Background(), Job{ID: 1})
	jobs.Publish(context.Background(), Job{ID: 2})
	jobs.Publish(context.Background(), Job{ID: 3})

	// Wait for all three async handlers before reading processed.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	jobs.Drain(ctx)

	mu.Lock()
	fmt.Println("processed count:", len(processed))
	mu.Unlock()

	// Output:
	// processed count: 3
}

// ExampleNew_withRecover shows bus-level panic recovery so a misbehaving
// handler cannot crash the process.
func ExampleNew_withRecover() {
	bus := emit.New(
		emit.WithRecover(func(topic string, id uint64, p any) {
			log.Printf("handler %d on %q panicked: %v", id, topic, p)
		}),
	)
	defer bus.Close()

	type Event struct{}
	topic := emit.NewTopic[Event](bus, "risky")

	topic.Subscribe(func(_ context.Context, _ Event) error {
		panic("unexpected nil pointer")
	})

	err := topic.Publish(context.Background(), Event{})
	if errors.Is(err, emit.ErrHandlerPanic) {
		fmt.Println("panic recovered, system stable")
	}

	// Output:
	// panic recovered, system stable
}
