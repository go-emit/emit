package emit

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrBusClosed is returned by Publish after [Bus.Close] is called.
	ErrBusClosed = errors.New("emit: bus is closed")

	// ErrHandlerPanic is wrapped in errors returned when a handler panics.
	// Present in the error chain only when [WithRecover] is configured.
	ErrHandlerPanic = errors.New("emit: handler panic")

	// ErrBufferFull is sent to [WithErrorHandler] when an async handler's
	// event buffer is full and an incoming event must be dropped.
	ErrBufferFull = errors.New("emit: async buffer full, event dropped")
)

// HandlerError records a single handler failure from a Publish call.
type HandlerError struct {
	Topic          string
	SubscriptionID uint64
	Err            error
}

func (e HandlerError) Error() string {
	return fmt.Sprintf("emit: handler %d on topic %q: %v", e.SubscriptionID, e.Topic, e.Err)
}

// Unwrap exposes the underlying handler error for errors.Is / errors.As.
func (e HandlerError) Unwrap() error { return e.Err }

// PublishError is returned by Publish when one or more synchronous handlers
// fail. It aggregates all failures so callers can inspect each one.
//
// Use errors.Is to check whether a specific sentinel is in the chain:
//
//	if errors.Is(err, context.DeadlineExceeded) { ... }
//
// Use errors.As to access the full list:
//
//	var pe *emit.PublishError
//	if errors.As(err, &pe) {
//	    for _, he := range pe.Errors { ... }
//	}
type PublishError struct {
	Errors []HandlerError
}

func (e *PublishError) Error() string {
	msgs := make([]string, len(e.Errors))
	for i, he := range e.Errors {
		msgs[i] = he.Error()
	}
	return strings.Join(msgs, "; ")
}

// Unwrap returns the individual errors as a slice, enabling errors.Is and
// errors.As to traverse all handler failures. This form of Unwrap (returning
// []error) was introduced in Go 1.20.
func (e *PublishError) Unwrap() []error {
	errs := make([]error, len(e.Errors))
	for i, he := range e.Errors {
		errs[i] = he
	}
	return errs
}
