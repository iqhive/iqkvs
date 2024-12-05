package kvtest_test

import (
	"bytes"
	"context"
	"iter"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// The slow-subscriber case is the one check in the suite that judges a store
// by how long its writes take, and a check about time can be wrong in both
// directions. A fixed bound can reject a slow writer even when no subscriber
// delays it. The bound is held both ways here, by the mechanism [TestTheSuiteFailsABrokenStore] uses
// and in a child of its own: the check must fail a store whose writer waits
// for a subscriber that has stopped reading until the subscriber reads again,
// and one whose writer waits the same way but only on a write that changes
// its key's value, and it must pass a store whose every Set takes six
// milliseconds, which is a thousand writes in over six seconds with nobody
// waiting for anybody. The fixed bound failed that store.
//
// The check gives every goroutine's stack before it fails, so that a stall in
// CI says where the writer waited, and the two stores it fails are held to
// that too: the child's output has to show the case's writes waiting in the
// store's Set. They are the only children that reach the timeout, so the
// stacks cost this test nothing it was not already spending.
//
// The child runs that one case, in one era, once. Every other check would
// take six milliseconds a Set over the slow store, and the case is what is
// under test.
func TestTheSlowSubscriberCheckTellsABlockedWriterFromASlowOne(t *testing.T) {
	if os.Getenv(watchTeethEnv) != "" {
		t.Skip("running as the child")
	}
	const subtest = "TestWatchTeethChild/AfterTheEpoch/Watch/SlowSubscriberNeverBlocksAWriter"
	args := append(teethChildArgs(os.Args[1:]),
		// Later than the selection teethChildArgs gives, so these are the ones
		// the flag package keeps.
		"-test.run=^TestWatchTeethChild$/^AfterTheEpoch$/^Watch$/^SlowSubscriberNeverBlocksAWriter$",
		"-test.count=1", "-test.v=true")

	for _, c := range []struct {
		name  string
		store string
		pass  bool
		want  string
	}{
		{
			name: "WriterWaitsForTheSubscriber", store: "a writer waits for a subscriber that stopped reading until it reads again",
			want: "writes stalled behind a subscriber that stopped reading",
		},
		{
			name: "WriterWaitsOnlyForAChange", store: "a writer that changes a value waits for a subscriber that stopped reading",
			want: "writes stalled behind a subscriber that stopped reading",
		},
		{
			name: "EveryWriteIsSlow", store: "every Set takes six milliseconds and none waits for a subscriber",
			pass: true, want: "--- PASS: " + subtest + " ",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(testutil.CleanupContext(t), os.Args[0], args...)
			cmd.Env = append(os.Environ(), watchTeethEnv+"="+c.name)
			out, err := cmd.CombinedOutput()
			switch {
			case c.pass && err != nil:
				t.Fatalf("the check failed a store in which %s:\n%s", c.store, tail(string(out), 30))
			case !c.pass && err == nil:
				t.Fatalf("the check passed a store in which %s:\n%s", c.store, tail(string(out), 30))
			}
			if !strings.Contains(string(out), c.want) {
				t.Errorf("the child's output for a store in which %s does not say %q:\n%s",
					c.store, c.want, tail(string(out), 30))
			}
			if c.pass {
				return
			}
			for _, frame := range stalledWriterFrames {
				if !strings.Contains(string(out), frame) {
					t.Errorf("the child's output for a store in which %s has no %q, so it does not show where the writer waited:\n%s",
						c.store, frame, tail(string(out), 30))
				}
			}
		})
	}
}

// TestWatchTeethChild is the child: the suite over one of the stores above.
func TestWatchTeethChild(t *testing.T) {
	name := os.Getenv(watchTeethEnv)
	if name == "" {
		t.Skip("run by TestTheSlowSubscriberCheckTellsABlockedWriterFromASlowOne")
	}
	var build func(*kvtest.Model) iqkvs.Store
	switch name {
	case "WriterWaitsForTheSubscriber":
		build = func(m *kvtest.Model) iqkvs.Store {
			return writerWaits{broken: broken{m}, mu: &sync.Mutex{}, subs: map[*waitingSub]struct{}{}}
		}
	case "WriterWaitsOnlyForAChange":
		build = func(m *kvtest.Model) iqkvs.Store {
			return changeWaits{writerWaits{broken: broken{m}, mu: &sync.Mutex{}, subs: map[*waitingSub]struct{}{}}}
		}
	case "EveryWriteIsSlow":
		build = func(m *kvtest.Model) iqkvs.Store { return everyWriteSlow{broken{m}} }
	default:
		t.Fatalf("no store here is called %q", name)
	}
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return build(kvtest.NewModel(clock))
	}, kvtest.WithClock(clock))
}

const watchTeethEnv = "IQKVS_KVTEST_WATCH_TEETH"

// stalledWriterFrames is what the stacks a failing child logs have to hold: the
// heading the check gives them, the case's writes, and the store's Set they
// wait in, which both stores that wait for a subscriber reach.
var stalledWriterFrames = []string{
	"every goroutine's stack",
	"github.com/iqhive/iqkvs/kvtest.stallWrites(",
	"github.com/iqhive/iqkvs/kvtest_test.writerWaits.Set(",
}

// writerWaits is a store whose writer waits for its subscribers, the way one
// whose fan-out is a blocking send to each subscriber does.
//
// Every Set hands each open subscription a token once the write is made, and
// a subscription takes its tokens back only when its subscriber asks for the
// next event. A subscriber that stops asking leaves them there, and once as
// many are waiting as the subscription's buffer holds, the next Set waits with
// them until the writer's context ends.
type writerWaits struct {
	broken
	mu   *sync.Mutex
	subs map[*waitingSub]struct{}
}

// waitingSub is one subscription's tokens, counted under a mutex up to size;
// taken says that tokens were taken back, and gone is closed when the
// subscription ends so that a Set waiting on it stops.
type waitingSub struct {
	mu     sync.Mutex
	size   int
	tokens int
	taken  chan struct{}
	gone   chan struct{}
}

// give hands the subscription a token, waiting while it holds as many as its
// buffer, until it ends or ctx does.
func (sub *waitingSub) give(ctx context.Context) error {
	for {
		sub.mu.Lock()
		if sub.tokens < sub.size {
			sub.tokens++
			room := sub.tokens < sub.size
			sub.mu.Unlock()
			if room {
				// Another Set may be waiting for the room this one left.
				sub.nudge()
			}
			return nil
		}
		sub.mu.Unlock()
		select {
		case <-sub.taken:
		case <-sub.gone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// takeAll takes every token back.
func (sub *waitingSub) takeAll() {
	sub.mu.Lock()
	sub.tokens = 0
	sub.mu.Unlock()
	sub.nudge()
}

func (sub *waitingSub) nudge() {
	select {
	case sub.taken <- struct{}{}:
	default:
	}
}

func (s writerWaits) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(ctx, key, value); err != nil {
		return err
	}
	s.mu.Lock()
	subs := make([]*waitingSub, 0, len(s.subs))
	for sub := range s.subs {
		subs = append(subs, sub)
	}
	s.mu.Unlock()
	for _, sub := range subs {
		if err := sub.give(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s writerWaits) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	size := o.Buffer
	if size <= 0 {
		size = iqkvs.DefaultWatchBuffer
	}
	return func(yield func(iqkvs.Event, error) bool) {
		sub := &waitingSub{size: size, taken: make(chan struct{}, 1), gone: make(chan struct{})}
		s.mu.Lock()
		s.subs[sub] = struct{}{}
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			delete(s.subs, sub)
			s.mu.Unlock()
			close(sub.gone)
		}()

		for e, err := range inner {
			// The subscriber is asking for the next event, so it has taken
			// everything written before it asked.
			sub.takeAll()
			if !yield(e, err) {
				return
			}
		}
	}
}

type changeWaits struct{ writerWaits }

func (s changeWaits) Set(ctx context.Context, key string, value []byte) error {
	old, found, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	if found && bytes.Equal(old, value) {
		return s.Model.Set(ctx, key, value)
	}
	return s.writerWaits.Set(ctx, key, value)
}

// everyWriteSlow is a store whose every Set takes six milliseconds, whether
// anybody is subscribed or not. Its other writes are the model's, which is
// enough here: Set is the only write the slow-subscriber case makes.
type everyWriteSlow struct{ broken }

func (s everyWriteSlow) Set(ctx context.Context, key string, value []byte) error {
	if ctx == nil {
		return s.Model.Set(ctx, key, value)
	}
	timer := time.NewTimer(6 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Model.Set(ctx, key, value)
}
