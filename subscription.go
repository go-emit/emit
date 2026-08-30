package emit

import "sync/atomic"

// Subscription is a handle to a registered event handler.
// Call [Subscription.Unsubscribe] to deregister; it is safe to call multiple times.
type Subscription struct {
	unsub func()
	done  atomic.Bool
}

// Unsubscribe deregisters the handler from its topic.
//
// After Unsubscribe returns, the handler will not be invoked for future
// Publish calls. In-flight async invocations may still be running; call
// [Bus.Close] to wait for them to finish.
//
// Unsubscribe is idempotent and safe to call from multiple goroutines;
// only the first call takes effect.
func (s *Subscription) Unsubscribe() {
	// nil guard: lets callers store *Subscription in a struct zero value and
	// call Unsubscribe unconditionally without initialisation checks.
	if s != nil && s.done.CompareAndSwap(false, true) {
		s.unsub()
	}
}
