package emit

import (
	"sync"
	"sync/atomic" // for atomic.Int64 fields
	"time"
)

// Metrics receives observability callbacks from a [Bus].
// Pass an implementation to [New] via [WithMetrics].
// All methods are called concurrently; implementations must be safe for
// concurrent use.
//
// The built-in [Stats] type is a ready-to-use in-memory implementation.
// For production, bridge to your metrics stack:
//
//	type promMetrics struct{ /* counters, histograms */ }
//	func (m *promMetrics) Published(topic string)                       { ... }
//	func (m *promMetrics) Handled(topic string, d time.Duration, err error) { ... }
//	func (m *promMetrics) Dropped(topic string)                         { ... }
type Metrics interface {
	// Published is called each time [TypedTopic.Publish] is invoked,
	// before any handlers are called.
	Published(topic string)

	// Handled is called after each handler invocation (sync or async)
	// with the topic name, elapsed time, and the handler's return value.
	Handled(topic string, duration time.Duration, err error)

	// Dropped is called when an async handler's buffer is full and the
	// incoming event cannot be delivered.
	Dropped(topic string)
}

// noopMetrics is the default implementation — all methods are no-ops.
type noopMetrics struct{}

func (noopMetrics) Published(string)                    {}
func (noopMetrics) Handled(string, time.Duration, error) {}
func (noopMetrics) Dropped(string)                      {}

// Stats is a thread-safe, in-memory [Metrics] implementation.
// Useful for testing, health endpoints, and development dashboards.
//
//	stats := &emit.Stats{}
//	bus := emit.New(emit.WithMetrics(stats))
//	// ... later:
//	snap := stats.Snapshot()
//	fmt.Printf("published=%d errors=%d dropped=%d\n",
//	    snap.Published, snap.Errors, snap.Dropped)
type Stats struct {
	mu        sync.RWMutex
	published map[string]*int64
	handled   map[string]*int64
	errored   map[string]*int64
	dropped   map[string]*int64

	// Bus-wide totals (cheaply accessible without the map lock).
	totalPublished atomic.Int64
	totalHandled   atomic.Int64
	totalErrored   atomic.Int64
	totalDropped   atomic.Int64
}

func (s *Stats) counter(m *map[string]*int64, topic string) *int64 {
	if *m == nil {
		*m = make(map[string]*int64)
	}
	c, ok := (*m)[topic]
	if !ok {
		var v int64
		(*m)[topic] = &v
		c = &v
	}
	return c
}

func (s *Stats) Published(topic string) {
	s.totalPublished.Add(1)
	s.mu.Lock()
	*s.counter(&s.published, topic)++
	s.mu.Unlock()
}

func (s *Stats) Handled(topic string, _ time.Duration, err error) {
	s.totalHandled.Add(1)
	s.mu.Lock()
	*s.counter(&s.handled, topic)++
	if err != nil {
		s.totalErrored.Add(1)
		*s.counter(&s.errored, topic)++
	}
	s.mu.Unlock()
}

func (s *Stats) Dropped(topic string) {
	s.totalDropped.Add(1)
	s.mu.Lock()
	*s.counter(&s.dropped, topic)++
	s.mu.Unlock()
}

// Snapshot returns a point-in-time copy of all counters.
func (s *Stats) Snapshot() StatsSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := StatsSnapshot{
		Published: s.totalPublished.Load(),
		Handled:   s.totalHandled.Load(),
		Errors:    s.totalErrored.Load(),
		Dropped:   s.totalDropped.Load(),
		ByTopic:   make(map[string]TopicSnapshot),
	}

	for topic, c := range s.published {
		ts := snap.ByTopic[topic]
		ts.Published = *c
		snap.ByTopic[topic] = ts
	}
	for topic, c := range s.handled {
		ts := snap.ByTopic[topic]
		ts.Handled = *c
		snap.ByTopic[topic] = ts
	}
	for topic, c := range s.errored {
		ts := snap.ByTopic[topic]
		ts.Errors = *c
		snap.ByTopic[topic] = ts
	}
	for topic, c := range s.dropped {
		ts := snap.ByTopic[topic]
		ts.Dropped = *c
		snap.ByTopic[topic] = ts
	}
	return snap
}

// StatsSnapshot holds a point-in-time copy of [Stats] counters.
type StatsSnapshot struct {
	Published int64
	Handled   int64
	Errors    int64
	Dropped   int64
	ByTopic   map[string]TopicSnapshot
}

// TopicSnapshot holds per-topic counters within a [StatsSnapshot].
type TopicSnapshot struct {
	Published int64
	Handled   int64
	Errors    int64
	Dropped   int64
}
