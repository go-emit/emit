package emit_test

// Benchmarks — run with:
//   go test -bench=. -benchmem -count=3
//
// Goal: publish to N synchronous subscribers with minimal allocations.
// The copy-on-read snapshot in Publish allocates one slice per call; that
// is the expected single allocation you'll see in BenchmarkPublish*.
//
// Async benchmarks measure the non-blocking fast path: the cost is a
// channel send rather than a handler call.

import (
	"context"
	"testing"

	"github.com/go-emit/emit"
)

func noop(_ context.Context, _ int) error { return nil }

func benchmarkPublishNSubs(b *testing.B, n int) {
	b.Helper()
	bus := emit.New()
	b.Cleanup(bus.Close)

	topic := emit.NewTopic[int](bus, b.Name())
	for range n {
		topic.Subscribe(noop)
	}

	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		topic.Publish(ctx, i)
	}
}

func BenchmarkPublish_1Sub(b *testing.B)   { benchmarkPublishNSubs(b, 1) }
func BenchmarkPublish_10Subs(b *testing.B) { benchmarkPublishNSubs(b, 10) }
func BenchmarkPublish_100Subs(b *testing.B) { benchmarkPublishNSubs(b, 100) }

func BenchmarkPublish_Async(b *testing.B) {
	bus := emit.New()
	b.Cleanup(bus.Close)

	topic := emit.NewTopic[int](bus, "async")
	topic.Subscribe(noop, emit.WithAsync(b.N+1)) // buffer large enough to never drop

	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		topic.Publish(ctx, i)
	}
}

func BenchmarkSubscribeUnsubscribe(b *testing.B) {
	bus := emit.New()
	b.Cleanup(bus.Close)

	topic := emit.NewTopic[int](bus, "sub-unsub")
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sub := topic.Subscribe(noop)
		sub.Unsubscribe()
	}
}

// BenchmarkPublish_NoSubs measures the overhead when there are no subscribers
// — this is the lower bound and reveals fixed per-Publish cost.
func BenchmarkPublish_NoSubs(b *testing.B) {
	bus := emit.New()
	b.Cleanup(bus.Close)
	topic := emit.NewTopic[int](bus, "nosubs")

	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		topic.Publish(ctx, i)
	}
}
