# Changelog

All notable changes to **emit** are documented here.
This project follows [Semantic Versioning](https://semver.org/) and
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

---

## [Unreleased]

## [1.0.0] — 2024-08-30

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

- **`emit.LogMiddleware[E]`** — built-in middleware that calls a log function
  after each handler invocation with the event and error.

- **`emit.RecoverMiddleware[E]`** — built-in middleware that catches panics
  from the wrapped handler and converts them to errors. Composes with bus-level
  `WithRecover`.

- **`emit.RetryMiddleware[E]`** — built-in middleware that retries the wrapped
  handler on error up to N times with a configurable delay. Respects context
  cancellation between attempts.

- **`emit/wire` sub-package** — lifecycle manager (`App`) and DI helpers:
  - `wire.New(opts...)` → `*App`
  - `wire.NewTopic[E](app, name)` — convenience wrapper for `emit.NewTopic`
  - `App.Wire(fns ...WireFunc)` — structured handler registration
  - `App.Track(subs ...)` — centralised subscription bookkeeping
  - `App.WaitAsync(ctx)` — delegates to `Bus.WaitAsync`
  - `App.Close()` — unsubscribes all tracked subs then closes the bus

### Changed

- `TypedTopic` internal async channel changed from `chan envelope[E]` to
  `chan item[E]` to support drain sentinels. **No public API change.**

## [0.1.0] — 2024-08-29

Initial release.

### Added

- `Bus`, `TypedTopic[E]`, `Subscription`
- Sync and async dispatch, `SubscribeOnce`, priority ordering
- Per-handler timeout (`WithTimeout`), panic recovery (`WithRecover`)
- `Metrics` interface, `Stats` in-memory implementation
- Zero external dependencies; Go 1.22+

[Unreleased]: https://github.com/go-emit/emit/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/go-emit/emit/compare/v0.1.0...v1.0.0
[0.1.0]: https://github.com/go-emit/emit/releases/tag/v0.1.0
