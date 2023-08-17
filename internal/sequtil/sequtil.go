// Package sequtil pulls callback sequences using goroutines and channels.
package sequtil

import "runtime"

// Pull2 adapts a synchronous pair sequence to next and stop functions.
// Calls to next and stop must be serialized by their caller. Stop is idempotent
// and waits for a started producer to finish; an unused producer never starts.
func Pull2[K, V any](seq func(func(K, V) bool)) (func() (K, V, bool), func()) {
	type pair struct {
		key   K
		value V
	}
	requests := make(chan struct{})
	results := make(chan pair)
	cancelled := make(chan struct{})
	done := make(chan struct{})
	started, stopped := false, false
	var failure any
	var panicked, exited bool

	start := func() {
		started = true
		go func() {
			normal, recovered := false, false
			defer func() {
				exited = !normal && !recovered
				panicked = !normal && recovered
				close(results)
				close(done)
			}()
			func() {
				defer func() {
					if !normal {
						failure = recover()
					}
				}()
				select {
				case <-cancelled:
					normal = true
					return
				case <-requests:
				}
				seq(func(key K, value V) bool {
					select {
					case <-cancelled:
						return false
					case results <- pair{key, value}:
					}
					select {
					case <-cancelled:
						return false
					case <-requests:
						return true
					}
				})
				normal = true
			}()
			if !normal {
				recovered = true
			}
		}()
	}
	propagate := func() {
		if panicked {
			panic(failure)
		}
		if exited {
			runtime.Goexit()
		}
	}
	end := func() (K, V, bool) {
		<-done
		stopped = true
		propagate()
		var key K
		var value V
		return key, value, false
	}
	next := func() (K, V, bool) {
		if stopped {
			var key K
			var value V
			return key, value, false
		}
		if !started {
			start()
		}
		select {
		case <-done:
			return end()
		case requests <- struct{}{}:
		}
		result, ok := <-results
		if !ok {
			return end()
		}
		return result.key, result.value, true
	}
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		close(cancelled)
		if started {
			<-done
			propagate()
		}
	}
	return next, stop
}

// Pull adapts a synchronous single-value sequence.
func Pull[V any](seq func(func(V) bool)) (func() (V, bool), func()) {
	next, stop := Pull2(func(yield func(V, struct{}) bool) {
		seq(func(value V) bool { return yield(value, struct{}{}) })
	})
	return func() (V, bool) { value, _, ok := next(); return value, ok }, stop
}
