# Changelog

All notable changes to **emit** are documented here.
This project follows [Semantic Versioning](https://semver.org/) and
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

---

## [Unreleased]

## [1.1.0] — 2026-08-31

### Added

- **`emit.TimeoutMiddleware[E]`** — wraps each handler invocation with a
  `context.WithTimeout`. Handlers that respect `ctx.Done()` will be cancelled
  after the configured duration. Complements the existing per-subscription
  `WithTimeout` option but applies to all subscriptions registered after `Use`.

- **`emit.SamplingMiddleware[E]`** — randomly processes only a fraction of
  events. Pass a rate in `[0.0, 1.0]`: `1.0` passes every event, `0.0` drops
  all. Sampled-out events are silently skipped (nil returned). Useful for
  high-volume telemetry topics where processing every event is too expensive.

- **`emit.CorrelationMiddleware[E]`** — ensures every handler invocation
  carries a correlation ID in its context. If the incoming context already
  has one (set via `WithCorrelationID`) it propagates unchanged; otherwise
  a new random 16-hex-character ID is injected. Retrieve the ID with
  `emit.CorrelationID(ctx)`.

- **`emit.CorrelationID(ctx)`** — extracts the correlation ID from a context.
  Returns `""` if none is present.

- **`emit.WithCorrelationID(ctx, id)`** — stores a correlation ID in a context
  before calling Publish, so it flows through to all handlers.

- **`emit.EventStore[E]`** — records events received on a topic and replays
  them on demand. Create with `NewEventStore(capacity)`; subscribe its
  `Handler()` to capture events; call `Replay(ctx, topic)` to republish the
  stored history. Ring-buffer eviction when capacity is exceeded. Useful for
  testing (seed a topic with known events), debugging (reprocess a production
  snapshot), and event-sourcing patterns (rebuild derived state).

## [1.0.0] — 2026-08-30

First stable release. The public API is now covered by Go's compatibility
promise: no breaking changes in the `v1.x` series.

### Added

- **`Bus.WaitAsync(ctx)`** — drain all async handlers across every topic
  without closing the bus. Useful between tests and in graceful-shutdown
  sequences.

- **`TypedTopic.Use(mw ...MiddlewareFunc[E])`** — add typed middleware to a
  topic. Middleware applies to subscriptions registered after `Use` is called.
  First argument is outermost (runs before the handler).

- **`MiddlewareFunc[E]`** type — `func(next HandlerFunc[E]) HandlerFunc[E]`
  for composing cross-cutting behaviour.

- **`TypedTopic.Drain(ctx)`** — wait until all events published before the
  call have been processed by every async handler on this topic. Uses a
  sentinel-in-channel technique so it correctly orders with concurrent
  publishes.

- **`emit.LogMiddleware[E]`** — log after each handler invocation.

- **`emit.RecoverMiddleware[E]`** — catch panics from the wrapped handler and
  convert them to errors. Composes with bus-level `WithRecover`.

- **`emit.RetryMiddleware[E]`** — retry the wrapped handler on error up to N
  times with a configurable delay. Respects context cancellation.

- **`emit.FilterMiddleware[E]`** — skip the handler when a predicate returns
  false. Applies to all subscriptions registered after `Use`.

- **`emit.WithFilter[E]`** subscribe option — per-subscription predicate;
  filtered events skip the entire middleware chain for that subscriber.

- **`emit.DeadLetter[E]`** type + **`emit.DeadLetterMiddleware[E]`** — route
  failed events to a dead-letter topic for inspection, alerting, or replay.
  Combine with `RetryMiddleware` so dead-lettering only fires after retries
  are exhausted.

- **`emit.ThrottleMiddleware[E]`** — token-bucket rate limiter; drops events
  and returns `ErrThrottled` when the bucket is empty. Non-blocking.

- **`emit.DedupeMiddleware[E]`** — skip duplicate events (same key within a
  configurable time window). Useful for idempotency on at-least-once delivery
  paths.

- **`emit.CircuitBreakerMiddleware[E]`** — open the circuit after N
  consecutive failures; reject events with `ErrCircuitOpen` until a timeout
  elapses, then probe with one request before closing again.

- **`ErrThrottled`**, **`ErrCircuitOpen`** sentinel errors.

- **`TypedTopic.SubscribeBatch`** — accumulate events and call a
  `BatchHandlerFunc[E]` once either `batchSize` events have queued or
  `flushInterval` elapses. Ideal for bulk database writes. Pending events are
  flushed on `Unsubscribe` and `Bus.Close`.

- **`emit/otel` sub-module** (`github.com/go-emit/emit/otel`) — optional
  OpenTelemetry integration with zero impact on projects that don't use it:
  - `NewMetrics(meter)` — `emit.Metrics` backed by OTel counters and a
    handler-duration histogram.
  - `TraceMiddleware[E](tracer, topicName)` — creates a span per handler
    invocation; propagates trace context from the event's context.

- **`emit/wire` sub-package** — lifecycle manager (`App`) and DI helpers:
  - `wire.New(opts...)` → `*App`
  - `wire.NewTopic[E](app, name)` — convenience wrapper for `emit.NewTopic`
  - `App.Wire(fns ...WireFunc)` — structured handler registration
  - `App.Track(subs ...)` — centralised subscription bookkeeping
  - `App.WaitAsync(ctx)` — delegates to `Bus.WaitAsync`
  - `App.Close()` — unsubscribes all tracked subs then closes the bus

### Fixed

- Async handler panics without `WithRecover` no longer crash the worker
  goroutine; they are caught, wrapped as `ErrHandlerPanic`, and delivered to
  `WithErrorHandler`.

- `Drain` no longer deadlocks when called concurrently with `Bus.Close`;
  the wait loop now also selects on the worker's `stopCh`.

- `RetryMiddleware` no longer leaks a timer goroutine when the context is
  cancelled mid-sleep.

### Changed

- `TypedTopic` internal async channel changed from `chan envelope[E]` to
  `chan item[E]` to support drain sentinels. **No public API change.**

- `Stats` per-topic counters now use plain integer operations under the
  existing mutex instead of redundant `atomic.AddInt64` / `atomic.LoadInt64`
  calls. **No behaviour change.**

## [0.1.0] — 2024-08-29

Initial release.

### Added

- `Bus`, `TypedTopic[E]`, `Subscription`
- Sync and async dispatch, `SubscribeOnce`, priority ordering
- Per-handler timeout (`WithTimeout`), panic recovery (`WithRecover`)
- `Metrics` interface, `Stats` in-memory implementation
- Zero external dependencies; Go 1.22+

[Unreleased]: https://github.com/go-emit/emit/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/go-emit/emit/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/go-emit/emit/compare/v0.1.0...v1.0.0
[0.1.0]: https://github.com/go-emit/emit/releases/tag/v0.1.0
