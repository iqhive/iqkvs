package kvtest

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// A resumed subscription that failed part of the way through was reported
// either as the failure it was or as a resumption that delivered fewer events
// than were made while nobody watched, and which one was a coin toss. The
// goroutine reading the subscription sent the error on one channel and closed
// the other, and collectFrom's select, finding both ready, chose between them
// at random. "A resumption delivered 1 events" sends the driver's author
// looking for lost history in a store whose stream broke.
//
// The case is decided many times because a single run passes half the time.
func TestCollectFromReportsWhyASubscriptionEnded(t *testing.T) {
	const runs = 200
	dropped := 0
	for range runs {
		rec := &fatalRecorder{TB: t}
		done := make(chan struct{})
		go func() {
			defer close(done)
			(&suite{}).collectFrom(rec, failsAfterOne{}, iqkvs.WatchOptions{}, 3)
		}()
		<-done
		switch {
		case strings.Contains(rec.said, errResumptionLost.Error()):
		case rec.said != "":
			t.Fatalf("collectFrom failed with something other than the error the subscription ended with: %s", rec.said)
		default:
			dropped++
		}
	}
	if dropped > 0 {
		t.Errorf("collectFrom returned %d times in %d with what arrived before the subscription failed, "+
			"and without the error it failed with", dropped, runs)
	}
}

// failsAfterOne is a watch that delivers one change and then fails, the way a
// resumption the backend abandons part of the way through does.
type failsAfterOne struct{}

var errResumptionLost = errors.New("kvtest: the backend abandoned the resumption")

func (failsAfterOne) Watch(context.Context, iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		if yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}, nil) {
			yield(iqkvs.Event{}, errResumptionLost)
		}
	}
}

// fatalRecorder stands in for a test so that a test can require a helper to
// fail it. A fatal failure is recorded and ends the goroutine, as it would end
// a test's, so the helper must run on a goroutine of its own.
type fatalRecorder struct {
	testing.TB
	said string
}

func (*fatalRecorder) Helper() {}

func (r *fatalRecorder) Fatalf(format string, args ...any) {
	r.said = fmt.Sprintf(format, args...)
	runtime.Goexit()
}
