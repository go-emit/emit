// Package wire provides lifecycle management for emit event buses and topics.
//
// Wire is framework-agnostic: it works with manual construction, uber/fx,
// google/wire, or any other dependency-injection approach because it has no
// external dependencies of its own.
//
// # Core type: App
//
// [App] bundles a [emit.Bus] with structured handler registration and automatic
// subscription cleanup on shutdown.
//
//	app := wire.New()
//
//	orders := wire.NewTopic[OrderPlaced](app, "order.placed")
//
//	app.Wire(
//	    func(b *emit.Bus) []*emit.Subscription {
//	        return []*emit.Subscription{
//	            orders.Subscribe(emailService.OnOrderPlaced),
//	            orders.Subscribe(analyticsService.OnOrderPlaced),
//	        }
//	    },
//	)
//
//	// On shutdown:
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	app.WaitAsync(ctx) // let last events drain
//	app.Close()        // unsubscribe all + close bus
//
// # Why not just call emit.New directly?
//
// You could. [App] adds two things:
//
//  1. [App.Track]: centralised subscription bookkeeping so callers don't
//     scatter defer sub.Unsubscribe() across many constructors.
//  2. [App.Wire]: a structured registration pattern that makes it easy to see
//     all handler wiring in one place, similar to fx.Invoke.
package wire

import (
	"context"
	"sync"

	"github.com/go-emit/emit"
)

// WireFunc registers event handlers on a Bus and returns the subscriptions to
// track for cleanup. Pass one or more WireFuncs to [App.Wire].
type WireFunc func(bus *emit.Bus) []*emit.Subscription

// App bundles a [emit.Bus] with centralised subscription tracking.
// Create with [New]; shut down with [App.Close].
// App is safe to use from multiple goroutines.
type App struct {
	// Bus is the underlying event bus. Access it directly when you need
	// bus-level configuration or pass it to emit.NewTopic.
	Bus *emit.Bus

	mu   sync.Mutex
	subs []*emit.Subscription
}

// New creates an App with a new [emit.Bus] configured by opts.
func New(opts ...emit.Option) *App {
	return &App{Bus: emit.New(opts...)}
}

// Track registers subscriptions for automatic [Subscription.Unsubscribe] when
// [App.Close] is called. Pass the *Subscription values returned by
// [emit.TypedTopic.Subscribe] or [emit.TypedTopic.SubscribeOnce].
func (a *App) Track(subs ...*emit.Subscription) {
	a.mu.Lock()
	a.subs = append(a.subs, subs...)
	a.mu.Unlock()
}

// Wire calls each fn with a.Bus and automatically tracks the returned
// subscriptions. Returns a for fluent chaining.
//
// Call Wire during application startup after all topics have been created.
// Prefer grouping all wiring in one place (e.g., a Setup function) rather
// than scattering calls across constructors.
func (a *App) Wire(fns ...WireFunc) *App {
	for _, fn := range fns {
		a.Track(fn(a.Bus)...)
	}
	return a
}

// WaitAsync calls [emit.Bus.WaitAsync], waiting for in-flight async handler
// invocations to complete without stopping the bus.
// Useful before [App.Close] in a graceful shutdown sequence.
func (a *App) WaitAsync(ctx context.Context) error {
	return a.Bus.WaitAsync(ctx)
}

// Close unsubscribes all tracked subscriptions, then closes the bus.
// The bus drains remaining async handlers before returning.
// Close is safe to call multiple times.
func (a *App) Close() {
	a.mu.Lock()
	subs := a.subs
	a.subs = nil
	a.mu.Unlock()

	for _, s := range subs {
		s.Unsubscribe()
	}
	a.Bus.Close()
}

// NewTopic is a package-level convenience function that creates or retrieves
// a topic on an App's bus without requiring the caller to import emit directly.
//
// It is a thin wrapper for [emit.NewTopic]; the type parameter E is the event.
func NewTopic[E any](a *App, name string) *emit.TypedTopic[E] {
	return emit.NewTopic[E](a.Bus, name)
}
