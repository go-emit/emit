# emit

[![CI](https://github.com/go-emit/emit/actions/workflows/ci.yml/badge.svg)](https://github.com/go-emit/emit/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/go-emit/emit.svg)](https://pkg.go.dev/github.com/go-emit/emit)
[![Go Report Card](https://goreportcard.com/badge/github.com/go-emit/emit)](https://goreportcard.com/report/github.com/go-emit/emit)

A generic, type-safe in-process event bus for Go.
Zero reflection in the dispatch path. Zero external dependencies.

```go
type OrderPlaced struct{ ID string; Total float64 }

bus    := emit.New()
orders := emit.NewTopic[OrderPlaced](bus, "order.placed")

orders.Subscribe(func(ctx context.Context, e OrderPlaced) error {
    log.Printf("order %s: $%.2f", e.ID, e.Total)
    return nil
})

orders.Publish(ctx, OrderPlaced{ID: "ord-1", Total: 99.99})
```

---

## The problem

As a Go service grows, packages need to react to things that happen in other
packages — an order is placed, a user registers, a payment is confirmed. The
three standard solutions each hit a wall.

### Solution 1: Direct calls

```go
// order/service.go
type Service struct {
    emailSvc    *email.Service     // must import email
    analyticsSvc *analytics.Service // must import analytics
    inventorySvc *inventory.Service // must import inventory
    // every new consumer = new field + new import
}

func (s *Service) PlaceOrder(ctx context.Context, o Order) error {
    if err := s.repo.Save(ctx, o); err != nil {
        return err
    }
    s.emailSvc.SendConfirmation(ctx, o)    // OrderService now knows about emails
    s.analyticsSvc.RecordSale(ctx, o)
    s.inventorySvc.ReserveItems(ctx, o)
    return nil
}
```

**Problems:**
- `OrderService` must import every package that cares about orders. Adding a
  fraud-detection service means editing `OrderService`.
- If `email` imports `order` for another reason, you get a **circular import**
  that the compiler refuses.
- Testing `PlaceOrder` in isolation requires constructing (or mocking) every
  downstream service.

### Solution 2: Interface injection

```go
type OrderObserver interface {
    OnOrderPlaced(ctx context.Context, o Order) error
}

type Service struct {
    observers []OrderObserver
}

func (s *Service) AddObserver(o OrderObserver) { ... }
```

**Problems:**
- Still tight coupling: `OrderService` manages a list of observers and must
  call each one. Fan-out, ordering, and error handling are all hand-rolled.
- Every event type needs its own interface. Twelve events → twelve interfaces.
- `observers` is usually a slice that callers mutate at setup time and never
  touch again — fragile and not goroutine-safe by default.

### Solution 3: Channels

```go
orderCh := make(chan Order, 64)

go func() {
    for o := range orderCh {
        emailSvc.SendConfirmation(o)
    }
}()
```

**Problems:**
- One channel, one consumer. Fan-out to N consumers requires N channels or a
  multiplexer you write yourself.
- No backpressure management, no error reporting, no graceful shutdown, no
  once-semantics. Every project reinvents these from scratch, usually with
  subtle bugs.

---

## How emit solves it

`emit` introduces a **named, typed topic** as the decoupling layer. Producers
publish events; consumers subscribe independently. Neither knows about the other.

```go
// order/service.go — no imports from email, analytics, or inventory
type Service struct {
    orderPlaced *emit.TypedTopic[OrderPlaced]
}

func (s *Service) PlaceOrder(ctx context.Context, o Order) error {
    if err := s.repo.Save(ctx, o); err != nil {
        return err
    }
    return s.orderPlaced.Publish(ctx, OrderPlaced{ID: o.ID, Total: o.Total})
    // done — OrderService doesn't know or care who's listening
}
```

```go
// email/service.go — subscribes without modifying order package
func NewEmailService(bus *emit.Bus) *EmailService {
    svc := &EmailService{ /* ... */ }
    svc.sub = emit.NewTopic[order.OrderPlaced](bus, "order.placed").
        Subscribe(svc.sendConfirmation)
    return svc
}

func (s *EmailService) Close() { s.sub.Unsubscribe() }
```

```go
// analytics/service.go — registers the same way, zero changes to order package
func NewAnalyticsService(bus *emit.Bus) *AnalyticsService {
    svc := &AnalyticsService{}
    svc.sub = emit.NewTopic[order.OrderPlaced](bus, "order.placed").
        Subscribe(svc.recordSale)
    return svc
}
```

Adding fraud detection tomorrow means writing one new file — not editing
`OrderService`.

---

## Common use cases

### 1. Domain events in Clean Architecture / DDD

The textbook use case. Each bounded context (orders, payments, inventory)
publishes events; other contexts subscribe without importing each other.

```go
// Shared event definitions — no business logic, safe to import anywhere.
// pkg/events/events.go
var (
    OrderPlaced    = emit.NewTopic[OrderPlacedEvent](AppBus, "order.placed")
    PaymentCharged = emit.NewTopic[PaymentEvent](AppBus, "payment.charged")
    UserRegistered = emit.NewTopic[UserEvent](AppBus, "user.registered")
)
```

### 2. Audit logging without touching business logic

Audit every important operation by subscribing with high priority. The business
logic packages never mention audit — the audit package subscribes itself.

```go
// audit/audit.go
func Register(bus *emit.Bus, logger *slog.Logger) {
    for _, topic := range allTopics(bus) {
        // high priority = audit runs before business handlers
        topic.Subscribe(writeAuditLog(logger), emit.WithPriority(100))
    }
}
```

### 3. Non-blocking HTTP handlers with async workers

Accept work immediately, process it in the background.

```go
// HTTP handler returns 202 instantly.
func (h *Handler) CreateExport(w http.ResponseWriter, r *http.Request) {
    req := parseRequest(r)
    h.exports.Publish(r.Context(), ExportRequested{ID: req.ID, Format: req.Format})
    w.WriteHeader(http.StatusAccepted)
}

// Background worker processes without blocking the HTTP response.
func NewExportWorker(bus *emit.Bus, storage Storage) *ExportWorker {
    w := &ExportWorker{storage: storage}
    w.sub = emit.NewTopic[ExportRequested](bus, "export.requested").
        Subscribe(w.process, emit.WithAsync(128))
    return w
}
```

### 4. Plugin / extension systems

Core application publishes lifecycle events; optional plugins subscribe. Adding
a plugin requires zero changes to core.

```go
// core/app.go publishes — knows nothing about plugins
h.lifecycle.Publish(ctx, AppStarted{Version: version, StartedAt: time.Now()})

// plugin/telemetry/telemetry.go subscribes — no core modification needed
emit.NewTopic[AppStarted](bus, "app.started").Subscribe(t.onStart)
emit.NewTopic[AppStopped](bus, "app.stopped").Subscribe(t.onStop)
```

### 5. Testing async side effects

`Drain` makes async assertions deterministic — no sleeps, no polls.

```go
func TestOrderConfirmationEmail(t *testing.T) {
    bus    := emit.New()
    emails := &fakeEmailSender{}

    // EmailService subscribes async (real-world config)
    NewEmailService(bus, emails)

    topic := emit.NewTopic[OrderPlaced](bus, "order.placed")
    topic.Publish(ctx, OrderPlaced{ID: "ord-99", Total: 29.99})

    // Wait for the async handler to finish — no time.Sleep needed.
    topic.Drain(context.Background())

    if emails.SentCount() != 1 {
        t.Errorf("expected 1 email, got %d", emails.SentCount())
    }
    bus.Close()
}
```

### 6. Feature flags / progressive rollout

Subscribe two handlers; one is active, one is no-op. Flip the flag to swap
behaviour without redeploying.

```go
orders.Subscribe(func(ctx context.Context, e OrderPlaced) error {
    if flags.Enabled("new-fulfillment-flow") {
        return newFulfillment.Process(ctx, e)
    }
    return oldFulfillment.Process(ctx, e)
})
```

---

## When NOT to use emit

emit is in-process only. It is **not** a substitute for:

- **Message queues** (Kafka, RabbitMQ, NATS) — if consumers run in different
  processes or on different machines, use a real message broker.
- **Event sourcing persistence** — emit does not store events. If you need
  replay, event history, or a durable audit log, you need a database.
- **Request/response** — if you need a return value from a specific recipient,
  a direct call or an RPC is clearer than a request-reply event pattern.

A rule of thumb: use emit when you want "fire and (optionally) forget" within
one process. Use a message broker when you cross a process or machine boundary.

---

## Install

```
go get github.com/go-emit/emit@latest
```

Requires **Go 1.22** or later.

---

## Core API

### Bus

A `Bus` owns the goroutines behind async subscriptions and holds shared
configuration. Create one per application (or per bounded context). Call
`Close` when the process shuts down — it drains all in-flight async handlers
before returning.

```go
bus := emit.New(
    emit.WithMetrics(myMetrics),
    emit.WithRecover(func(topic string, id uint64, p any) {
        slog.Error("handler panic", "topic", topic, "panic", p)
    }),
)
defer bus.Close()
```

### Topic

`NewTopic[E](bus, name)` creates or retrieves a named topic for event type `E`.
Two calls with the same name and type return the same `*TypedTopic[E]`. A
mismatch in event type **panics at startup** — it turns a wiring mistake into
an immediate, obvious crash rather than a silent runtime misbehaviour.

```go
// pkg/events/events.go — declare once, use anywhere
var OrderPlaced = emit.NewTopic[OrderPlacedEvent](AppBus, "order.placed")
```

**Why a package-level function, not `bus.NewTopic[E](name)`?**
Go does not allow generic methods. `emit.NewTopic[E](bus, name)` is the
standard workaround used across the Go generics ecosystem.

### Subscription

`Subscribe` returns a `*Subscription`. Call `Unsubscribe` to deregister; it is
idempotent and safe to call from multiple goroutines.

```go
func NewEmailService(bus *emit.Bus) *EmailService {
    svc := &EmailService{}
    svc.sub = emit.NewTopic[UserRegistered](bus, "user.registered").
        Subscribe(svc.onUserRegistered)
    return svc
}

func (s *EmailService) Close() { s.sub.Unsubscribe() }
```

---

## Dispatch modes

### Synchronous (default)

Handlers run in the caller's goroutine in priority order. `Publish` blocks
until all sync handlers return and collects errors into `*PublishError`.

```go
if err := topic.Publish(ctx, event); err != nil {
    var pe *emit.PublishError
    errors.As(err, &pe)
    for _, he := range pe.Errors {
        log.Printf("handler %d failed: %v", he.SubscriptionID, he.Err)
    }
}
```

Use sync dispatch when:
- Handler errors must be reported to the publisher.
- Ordering guarantees matter (each event fully processed before the next).
- The handler is fast (< 1 ms).

### Asynchronous

Register with `WithAsync(bufferSize)`. The handler runs in a bus-owned
goroutine; `Publish` returns immediately after enqueuing the event.

```go
topic.Subscribe(handler, emit.WithAsync(128))
```

When the buffer is full, the event is dropped: `Metrics.Dropped` is called and
the handler's `WithErrorHandler` callback (if set) receives `ErrBufferFull`.

Use async dispatch when:
- The publisher must not block on slow consumers (HTTP handlers, hot loops).
- The handler does I/O (email, database writes, analytics).
- Occasional dropped events are acceptable, or you size the buffer to absorb bursts.

---

## Options reference

### Bus options

| Option | When to use |
|---|---|
| `WithMetrics(m)` | Production observability — pass a Prometheus/OTel bridge |
| `WithRecover(fn)` | Prevent a buggy handler from crashing the process |

### Subscription options

| Option | When to use |
|---|---|
| `WithAsync(n)` | Non-blocking delivery; n = event buffer depth (0 = default 64) |
| `WithTimeout(d)` | Bound slow handlers; handler sees ctx cancelled after d |
| `WithPriority(p)` | Audit/security handlers that must run before business logic |
| `WithErrorHandler(fn)` | React to async errors or dropped events |

---

## Middleware

`TypedTopic.Use(mw...)` adds typed middleware to a topic. The first argument is
**outermost** — it wraps the entire chain and runs first before the handler.
Middleware applies to subscriptions registered **after** the `Use` call.

```go
orders := emit.NewTopic[Order](bus, "orders").
    Use(
        // Outermost: sees the final error after all retries.
        emit.LogMiddleware[Order](func(ctx context.Context, e Order, err error) {
            if err != nil {
                slog.ErrorContext(ctx, "order handler failed", "id", e.ID, "err", err)
            }
        }),
        // Middle: retries the inner chain up to 3 times.
        emit.RetryMiddleware[Order](3, 50*time.Millisecond),
        // Innermost: catches panics from the handler, turns them into errors.
        emit.RecoverMiddleware[Order](nil),
    )
```

Call stack per invocation:
```
LogMiddleware → RetryMiddleware → RecoverMiddleware → handler
```

### Batch processing

`SubscribeBatch` accumulates events and calls a single handler with a slice —
ideal for database writers where one `INSERT ... VALUES (…),(…)` is far cheaper
than N individual inserts.

```go
orders := emit.NewTopic[Order](bus, "order.placed")

orders.SubscribeBatch(func(ctx context.Context, batch []Order) error {
    return db.BulkInsert(ctx, batch)
}, 100, 500*time.Millisecond) // flush at 100 events OR 500 ms, whichever first
```

The batch is flushed automatically on `Unsubscribe` and `Bus.Close` so no
events are silently lost during shutdown.

### Built-in middleware

| Middleware | Solves |
|---|---|
| `LogMiddleware[E](fn)` | Observability without modifying every handler |
| `RecoverMiddleware[E](onPanic)` | Stop a panicking handler from crashing the worker goroutine |
| `RetryMiddleware[E](n, delay)` | Transient errors from databases, HTTP calls, queues |
| `FilterMiddleware[E](predicate)` | Skip handler for events that don't match a condition (topic-wide) |
| `WithFilter[E](predicate)` | Same as FilterMiddleware but per-subscription, not per-topic |
| `DeadLetterMiddleware[E](dlq)` | Route failed events to a dead-letter topic after retries exhausted |
| `ThrottleMiddleware[E](rps, burst)` | Rate-limit handler calls; drop excess events with `ErrThrottled` |
| `DedupeMiddleware[E](keyFn, window)` | Drop duplicate events (same key) within a time window |
| `CircuitBreakerMiddleware[E](n, timeout)` | Stop hammering a failing downstream; open circuit after N failures |

### Writing custom middleware

Any function with the signature `func(next HandlerFunc[E]) HandlerFunc[E]` is
middleware. A complete tracing example:

```go
func TracingMiddleware[E any](tracer trace.Tracer, opName string) emit.MiddlewareFunc[E] {
    return func(next emit.HandlerFunc[E]) emit.HandlerFunc[E] {
        return func(ctx context.Context, event E) error {
            ctx, span := tracer.Start(ctx, opName)
            defer span.End()
            err := next(ctx, event)
            if err != nil {
                span.RecordError(err)
                span.SetStatus(codes.Error, err.Error())
            }
            return err
        }
    }
}
```

---

## Draining and graceful shutdown

### Why it matters

`bus.Close()` stops accepting new events and waits for all in-flight async
handlers to finish. But in a typical graceful shutdown you want to:

1. Stop accepting new HTTP requests (e.g. remove from load balancer).
2. Let in-flight requests finish and publish their events.
3. Let the event handlers finish processing those events.
4. Only then exit.

Step 3 is what `Drain` and `WaitAsync` enable.

### `TypedTopic.Drain(ctx)`

Waits until every event published on this topic before the call has been
processed by all async handlers.

```go
// Graceful shutdown for a single topic.
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

stopHTTP()                     // 1. stop new requests
topic.Drain(shutdownCtx)       // 2. drain async handlers for this topic
bus.Close()                    // 3. clean up
```

Also invaluable in tests — no more `time.Sleep`:

```go
topic.Publish(ctx, UserRegistered{Email: "alice@example.com"})
topic.Drain(context.Background())  // wait for handler
assert.Equal(t, 1, emailsSent)    // now safe to assert
```

### `Bus.WaitAsync(ctx)`

Drains all topics registered on the bus at once.

```go
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

stopHTTP()
bus.WaitAsync(shutdownCtx) // drain every topic
bus.Close()
```

---

## `emit/otel` — OpenTelemetry integration

`emit/otel` is a separate module so importing the core library never pulls in
OTel dependencies for projects that don't use it.

```
go get github.com/go-emit/emit/otel@latest
```

### Metrics

```go
import otelemit "github.com/go-emit/emit/otel"

meter := otel.GetMeterProvider().Meter("my-service")
m, err := otelemit.NewMetrics(meter)
bus := emit.New(emit.WithMetrics(m))
```

Records four instruments per topic: `emit.published`, `emit.handled`,
`emit.dropped` (counters) and `emit.handler_duration` (histogram).

### Tracing

```go
tracer := otel.GetTracerProvider().Tracer("my-service")

orders := emit.NewTopic[Order](bus, "order.placed")
orders.Use(otelemit.TraceMiddleware[Order](tracer, "order.placed"))
```

Creates a span named `"emit.handle order.placed"` for every handler invocation.
The span inherits the trace context from the event's context (set by the
publisher if it holds an active span), so traces span across the publish→handle
boundary automatically.

---

## `emit/wire` — lifecycle management

### The problem it solves

In a service with many packages, subscriptions are set up in many constructors.
When it's time to shut down, you need to remember to `Unsubscribe` each one.
Forgetting leaks goroutines and causes panics ("send on closed channel") after
the bus closes.

```go
// Without wire — easy to forget an Unsubscribe somewhere in the tree.
type App struct {
    orderSub   *emit.Subscription
    paymentSub *emit.Subscription
    shipSub    *emit.Subscription
    // ...
}

func (a *App) Close() {
    a.orderSub.Unsubscribe()
    a.paymentSub.Unsubscribe()
    a.shipSub.Unsubscribe()  // oops, missed this one last month
    a.bus.Close()
}
```

### The solution

`wire.App` centralises subscription tracking. Every subscription returned from
`app.Wire(...)` is automatically unsubscribed when `app.Close()` is called.

```go
import "github.com/go-emit/emit/wire"

app := wire.New(
    emit.WithMetrics(stats),
    emit.WithRecover(panicHandler),
)

// Create topics.
orders  := wire.NewTopic[OrderPlaced](app, "order.placed")
shipped := wire.NewTopic[OrderShipped](app, "order.shipped")

// Register all handlers in one place — easy to audit, easy to change.
app.Wire(
    func(b *emit.Bus) []*emit.Subscription {
        return []*emit.Subscription{
            orders.Subscribe(emailSvc.OnOrderPlaced),
            orders.Subscribe(analyticsSvc.OnOrderPlaced, emit.WithAsync(128)),
            orders.Subscribe(fraudSvc.CheckOrder, emit.WithPriority(10)),
        }
    },
    func(b *emit.Bus) []*emit.Subscription {
        return []*emit.Subscription{
            shipped.Subscribe(warehouseSvc.OnOrderShipped, emit.WithAsync(64)),
        }
    },
)

// Graceful shutdown — everything tracked by App is cleaned up.
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
app.WaitAsync(shutdownCtx) // drain all in-flight events
app.Close()                // unsubscribe all + close bus
```

`wire.App` has no external dependencies. It works with plain Go, `uber/fx`,
`google/wire`, or any other DI approach.

---

## Metrics and observability

Implement `emit.Metrics` to bridge to any observability stack:

```go
type promMetrics struct {
    publishedTotal *prometheus.CounterVec  // labels: topic
    handledTotal   *prometheus.CounterVec  // labels: topic, status
    droppedTotal   *prometheus.CounterVec  // labels: topic
    handlerLatency *prometheus.HistogramVec // labels: topic
}

func (m *promMetrics) Published(topic string) {
    m.publishedTotal.WithLabelValues(topic).Inc()
}
func (m *promMetrics) Handled(topic string, d time.Duration, err error) {
    status := "ok"
    if err != nil { status = "error" }
    m.handledTotal.WithLabelValues(topic, status).Inc()
    m.handlerLatency.WithLabelValues(topic).Observe(d.Seconds())
}
func (m *promMetrics) Dropped(topic string) {
    m.droppedTotal.WithLabelValues(topic).Inc()
}
```

For tests and development, use the built-in `Stats`:

```go
stats := &emit.Stats{}
bus   := emit.New(emit.WithMetrics(stats))
// ...
snap := stats.Snapshot()
fmt.Printf("published=%d handled=%d errors=%d dropped=%d\n",
    snap.Published, snap.Handled, snap.Errors, snap.Dropped)
// Per-topic: snap.ByTopic["order.placed"].Published
```

---

## Performance

Benchmarks on Apple M5, Go 1.22 (`go test -bench=. -benchmem -count=2`):

| Scenario | ns/op | allocs/op | Notes |
|---|---|---|---|
| Publish, 1 subscriber | 46 | 0 | slice stack-allocated by compiler |
| Publish, 10 subscribers | 431 | 1 | one heap alloc for snapshot slice |
| Publish, 100 subscribers | 4 287 | 1 | still one alloc |
| Publish, async (non-blocking) | ~27 | 0 | channel send only |
| Subscribe + Unsubscribe | 74 | 4 | |
| Publish, no subscribers | 4 | 0 | atomic load + noop metrics |

**Key numbers to know:**

- One allocation per `Publish` regardless of subscriber count — the subscriber
  snapshot slice. With one subscriber the compiler elides it entirely.
- No reflection anywhere in the dispatch path.
- Async publish is faster than sync (20–75 ns vs 46+ ns) because it's just a
  channel send with no handler execution.

---

## Comparison with alternatives

| | emit | asaskevich/eventbus | mustafaturan/bus | Raw channels |
|---|---|---|---|---|
| Type safety | ✅ generics | ❌ `interface{}` | ❌ stringly-typed | ⚠️ per-channel |
| Reflection in hot path | ❌ none | ✅ required | ✅ required | ❌ none |
| Fan-out | ✅ built-in | ✅ built-in | ✅ built-in | ❌ manual |
| Middleware | ✅ typed | ❌ | ❌ | ❌ |
| Async with backpressure | ✅ | ⚠️ basic | ⚠️ basic | ⚠️ manual |
| Graceful drain | ✅ `Drain` / `WaitAsync` | ❌ | ❌ | ❌ manual |
| Lifecycle management | ✅ `wire.App` | ❌ | ❌ | ❌ |
| External dependencies | ❌ none | ❌ none | ❌ none | ❌ none |
| Last meaningful update | 2024 | 2020 | 2021 | — |

---

## Design decisions

**Why copy-on-read in `Publish`?**
We snapshot `t.subs` under an `RLock` and iterate the copy while holding no
lock. This prevents deadlocks when a handler calls `Publish` or `Subscribe` on
the same topic. The cost is one slice allocation per `Publish` — unavoidable and
acceptable for an event bus.

**Why CAS for `SubscribeOnce`?**
A mutex check has a TOCTOU window: two concurrent `Publish` calls can both read
`fired == false` before either writes `true`. `atomic.Bool.CompareAndSwap`
atomically reads-and-conditionally-writes, guaranteeing at-most-once delivery
regardless of concurrency.

**Why drain sentinels instead of checking `len(ch) == 0`?**
`len(ch) == 0` is a snapshot that can become stale the instant after you read
it. A drain sentinel is enqueued *after* the events you care about — when the
worker processes it, all preceding events are guaranteed to have been handled.
Order in the channel is the mechanism, not a point-in-time counter.

**Why `middleware` applies to future subscriptions only?**
Retroactive middleware would silently change the behaviour of existing
subscriptions — adding `RecoverMiddleware` globally after the fact would wrap
handlers that were deliberately written to propagate panics. Explicit over
implicit: call `Use` before `Subscribe`, or use the fluent chain.

---

## Contributing

Pull requests welcome. Please add tests for new behaviour and run
`go test -race ./...` before submitting.

## License

MIT — see [LICENSE](LICENSE).
