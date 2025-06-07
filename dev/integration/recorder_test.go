package integration

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

// recorderTB stands in for a test so that this package's own failure paths can
// be exercised.
//
// A harness whose assertions have never fired is a harness nobody has checked:
// the cleanup that must fail when a prefix survives is the clause this exists
// for, and the only way to run it is to give the harness something that records
// a failure instead of being one. The embedded interface supplies what is not
// overridden and points at the real test, so an unexpected call is reported
// where it happened.
type recorderTB struct {
	testing.TB

	mu       sync.Mutex
	failures []string
	skips    []string
	cleanups []func()
}

// fatalPanic and skipPanic end a recorded test the way Fatalf and Skipf end a
// real one.
//
// They exist because the real ones do not return: code written after a skip is
// written on the understanding that it never runs, and a stand-in that returned
// would run it against the nil configuration the skip was there to avoid.
type (
	fatalPanic string
	skipPanic  string
)

func (r *recorderTB) Helper() {}

func (r *recorderTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recorderTB) Error(args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprint(args...))
}

func (r *recorderTB) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	panic(fatalPanic(fmt.Sprintf(format, args...)))
}

func (r *recorderTB) Fatal(args ...any) {
	r.Error(args...)
	panic(fatalPanic(fmt.Sprint(args...)))
}

func (r *recorderTB) Skipf(format string, args ...any) {
	r.mu.Lock()
	r.skips = append(r.skips, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	panic(skipPanic(fmt.Sprintf(format, args...)))
}

func (r *recorderTB) Skip(args ...any) {
	r.mu.Lock()
	r.skips = append(r.skips, fmt.Sprint(args...))
	r.mu.Unlock()
	panic(skipPanic(fmt.Sprint(args...)))
}

// run calls fn and absorbs the stop that a recorded Fatalf or Skipf makes, so
// that the test can go on to read what was reported.
func (r *recorderTB) run(fn func()) {
	defer func() {
		switch stop := recover().(type) {
		case nil, fatalPanic, skipPanic:
		default:
			panic(stop)
		}
	}()
	fn()
}

func (r *recorderTB) Cleanup(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanups = append(r.cleanups, fn)
}

// runCleanups runs what was registered, last first, as a test does.
func (r *recorderTB) runCleanups() {
	r.mu.Lock()
	pending := r.cleanups
	r.cleanups = nil
	r.mu.Unlock()

	for _, fn := range slices.Backward(pending) {
		fn()
	}
}

// reported returns the failures, so that a test can insist on which one fired.
func (r *recorderTB) reported() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]string, len(r.failures))
	copy(out, r.failures)
	return out
}

// saw reports whether any failure mentions the fragment.
func (r *recorderTB) saw(fragment string) bool {
	for _, f := range r.reported() {
		if strings.Contains(f, fragment) {
			return true
		}
	}
	return false
}

// skipSaid reports whether any skip mentions the fragment.
//
// It is separate from [recorderTB.saw] because a skip is not a failure and the
// two must not be read through one accessor: a row that skipped for a reason
// somebody wrote down and a row that failed saying the same words are opposite
// outcomes, and a test that could not tell them apart would pass on either.
func (r *recorderTB) skipSaid(fragment string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, skip := range r.skips {
		if strings.Contains(skip, fragment) {
			return true
		}
	}
	return false
}

// skipped reports whether the harness skipped the test.
func (r *recorderTB) skipped() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.skips) > 0
}
