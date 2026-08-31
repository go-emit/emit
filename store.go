package emit

import (
	"context"
	"sync"
)

// EventStore records events published to a topic and allows replaying them.
// It is safe for concurrent use.
//
// Create a store, subscribe its Handler to a topic, then call Replay to
// re-publish every recorded event to any topic:
//
//	store := emit.NewEventStore[Order](500)
//	orders.Subscribe(store.Handler())
//
//	// Later — replay to the same or a different topic.
//	store.Replay(ctx, orders)
//
// Capacity limits how many events are kept. When the store is full the oldest
// event is evicted before each new one is appended (ring-buffer behaviour).
// A capacity of 0 means unlimited.
type EventStore[E any] struct {
	mu       sync.RWMutex
	events   []E
	capacity int
}

// NewEventStore creates an EventStore with the given capacity.
// Pass 0 for unlimited capacity.
func NewEventStore[E any](capacity int) *EventStore[E] {
	return &EventStore[E]{capacity: capacity}
}

// Handler returns a [HandlerFunc] that records every event it receives.
// Subscribe this to a topic to capture its events:
//
//	orders.Subscribe(store.Handler())
func (s *EventStore[E]) Handler() HandlerFunc[E] {
	return func(_ context.Context, event E) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.capacity > 0 && len(s.events) >= s.capacity {
			// Evict oldest to stay within capacity (ring-buffer behaviour).
			s.events = s.events[1:]
		}
		s.events = append(s.events, event)
		return nil
	}
}

// Events returns a snapshot of all stored events in the order they were received.
func (s *EventStore[E]) Events() []E {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]E, len(s.events))
	copy(out, s.events)
	return out
}

// Len returns the number of currently stored events.
func (s *EventStore[E]) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.events)
}

// Clear removes all stored events.
func (s *EventStore[E]) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = s.events[:0]
}

// Replay publishes all stored events to topic in the order they were recorded.
// It stops and returns the first error from Publish, if any.
//
// Use Replay for testing (seed a topic with known events), debugging
// (re-process events from a production snapshot), or event-sourcing patterns
// (rebuild state from stored history).
func (s *EventStore[E]) Replay(ctx context.Context, topic *TypedTopic[E]) error {
	for _, e := range s.Events() {
		if err := topic.Publish(ctx, e); err != nil {
			return err
		}
	}
	return nil
}
