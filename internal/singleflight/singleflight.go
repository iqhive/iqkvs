// Package singleflight shares one execution among concurrent callers asking for
// the same key.
//
// It exists because two places need it and neither may take a dependency for
// it. Section 25 asks the loading middleware for single-flight and asks the
// tiered store for single-flight on the L2 fill, and the obvious library,
// golang.org/x/sync/singleflight, is third-party: the root may not take it, and
// a middleware module that took it would hand the dependency to everyone who
// used the middleware. A map of in-flight calls guarded by a mutex is a small
// amount of standard library, and writing it once here is what stops it being
// written twice and fixed once.
//
// # The context a flight runs under
//
// This is the whole of the difficulty, and a package that has not chosen a
// shape has chosen one by accident.
//
// A flight started by one caller and joined by another runs under a single
// context. If that context is the first caller's, then the first caller's
// cancellation kills the second caller's load and the first caller's deadline
// bounds the second caller's wait: one cancelled request cancels ten others,
// and nothing about it is visible until production.
//
// So a flight runs under a context of its own, supplied by the caller of [Do]
// and belonging to no request. Each waiter is released by its own context
// without disturbing the flight, and a waiter released that way gets its own
// context's error rather than a result. The flight continues for whoever is
// left, and finishes even if everyone has gone, because the result of a load
// nobody is waiting for is still a value the caller after them will want.
//
// The consequence to state plainly: an error from a flight came from a context
// that was not the waiter's, and so did a timeout. A caller who sees a deadline
// exceeded here is seeing the flight's deadline and not their own.
//
// # A function that panics
//
// A flight runs on a goroutine of its own, where no caller's recover can reach
// it, so a panic in it is raised again in every waiter as a [*PanicError],
// which carries the original value and the stack it came from. Each of them can
// recover it as they would have had they called the function themselves.
//
// If every waiter has gone by then there is nobody to raise it in, and it is
// raised on the flight's goroutine, which ends the program, as a panic on any
// goroutine nobody recovers does. Swallowing it would hide the defect.
package singleflight

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
)

// PanicError is what a panic in a flight is raised again as.
type PanicError struct {
	// Value is what the function panicked with.
	Value any
	// Stack is the flight's stack, which the waiter's own does not show.
	Stack []byte
}

// Error returns the original value and the stack it came from.
func (p *PanicError) Error() string { return fmt.Sprintf("%v\n\n%s", p.Value, p.Stack) }

// Unwrap returns the original value where it was an error.
func (p *PanicError) Unwrap() error {
	err, _ := p.Value.(error)
	return err
}

// Group is a set of flights, at most one in flight per key.
//
// The zero value is ready to use and must not be copied after first use.
type Group[T any] struct {
	mu      sync.Mutex
	flights map[string]*flight[T]

	// running counts the flights in progress, and idle is broadcast when the
	// last of them finishes.
	//
	// A sync.WaitGroup would be the obvious thing and is the wrong thing: a
	// group is waited on by a Close while callers may still be starting
	// flights, and a WaitGroup that reaches zero and is then added to while a
	// Wait is in progress panics. A counter and a condition variable under the
	// mutex this type already holds have no such rule, and the race detector
	// found the difference on the first run of a Close under it.
	running int
	idle    *sync.Cond
}

// flight is one shared execution.
type flight[T any] struct {
	done  chan struct{}
	value T
	err   error

	// waiters, landed, panicked and exited are guarded by the group's mutex
	// until done is closed. waiters is how many callers have not given up, so
	// that a panic is known to have somebody to be raised in, and landed is
	// set with the outcome, so that a waiter giving up at that moment knows
	// it has been counted on.
	waiters  int
	landed   bool
	panicked *PanicError
	exited   bool
}

// result is what a waiter gets from a flight that has landed.
func (f *flight[T]) result(joined bool) (T, bool, error) {
	switch {
	case f.panicked != nil:
		panic(f.panicked)
	case f.exited:
		runtime.Goexit()
	}
	return f.value, joined, f.err
}

// Do returns the result of fn for key, running fn once however many callers ask
// at the same time.
//
// start supplies the context fn runs under, and the cancel it returns is called
// when fn returns. It is called only by the caller that begins the flight, so
// what it returns must not be derived from any one caller's context; see the
// package documentation for why.
//
// The second result reports that this caller joined a flight somebody else
// began, which is what a test asserts on and what a metric counts.
func (g *Group[T]) Do(
	ctx context.Context,
	key string,
	start func() (context.Context, context.CancelFunc),
	fn func(context.Context) (T, error),
) (T, bool, error) {
	g.mu.Lock()
	if g.flights == nil {
		g.flights = make(map[string]*flight[T])
	}
	f, joined := g.flights[key]
	if !joined {
		f = &flight[T]{done: make(chan struct{})}
		g.flights[key] = f
		g.running++
	}
	f.waiters++
	g.mu.Unlock()

	if !joined {
		// A goroutine even for the caller that begins the flight, because that
		// caller has to be released by its own context like every other. A
		// flight running on the first caller's goroutine could not be left
		// behind by the caller who started it.
		go g.fly(key, f, start, fn)
	}

	select {
	case <-f.done:
		return f.result(joined)
	case <-ctx.Done():
		g.mu.Lock()
		f.waiters--
		panicked := f.landed && f.panicked != nil
		g.mu.Unlock()
		if panicked {
			// The flight found somebody waiting and left the panic to them.
			return f.result(joined)
		}
		var zero T
		return zero, joined, ctx.Err()
	}
}

// fly runs one flight and hands its outcome to whoever is waiting.
func (g *Group[T]) fly(key string, f *flight[T], start func() (context.Context, context.CancelFunc),
	fn func(context.Context) (T, error),
) {
	defer g.finished()

	returned := false
	defer func() {
		var panicked *PanicError
		if !returned {
			// Nothing to recover means that fn ended its goroutine, as a
			// test's FailNow does.
			if r := recover(); r != nil {
				panicked = &PanicError{Value: r, Stack: debug.Stack()}
			}
		}

		g.mu.Lock()
		delete(g.flights, key)
		f.landed = true
		f.panicked = panicked
		f.exited = !returned && panicked == nil
		abandoned := f.waiters == 0
		g.mu.Unlock()
		close(f.done)

		if panicked != nil && abandoned {
			panic(panicked)
		}
	}()

	fctx, cancel := start()
	defer cancel()
	f.value, f.err = fn(fctx)
	returned = true
}

// finished records that one flight has ended.
func (g *Group[T]) finished() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.running--
	if g.running == 0 && g.idle != nil {
		g.idle.Broadcast()
	}
}

// Wait blocks until no flight is running.
//
// It is what a Close calls: work started on a caller's behalf outlives that
// caller by design, and a store that returned from Close with loads still
// running would be leaving goroutines behind. It does not stop new flights from
// starting; the caller stops those before calling this.
func (g *Group[T]) Wait() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.idle == nil {
		g.idle = sync.NewCond(&g.mu)
	}
	for g.running > 0 {
		g.idle.Wait()
	}
}

// Len reports how many flights are in progress. It is for tests and for a
// metric, and it is a sample rather than a promise.
func (g *Group[T]) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.flights)
}
