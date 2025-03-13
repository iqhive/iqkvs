package memory_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory"
)

// errTargetRefused is what the target returns for the key a test wants to fail,
// so that a test can watch an acknowledged write fail after the fact.
var errTargetRefused = errors.New("the target refused this write")

// gatedTarget is a real store whose writes take exactly as long as the test
// says they do.
//
// The gate opens in two ways, because the queue's order depends on where the
// drain goroutine has got to and one of the two places is only reachable by
// letting it move on. [gatedTarget.open] releases every write from here on;
// [gatedTarget.step] releases exactly one, leaving the gate shut behind it.
type gatedTarget struct {
	store   *memory.ReadMostly
	hold    chan struct{}
	failKey string

	mu  sync.Mutex
	log []string
}

func newGatedTarget(t *testing.T, shut bool) *gatedTarget {
	t.Helper()
	g := &gatedTarget{
		store: memory.NewReadMostly(memory.Config{}),
		hold:  make(chan struct{}),
	}
	if !shut {
		close(g.hold)
	}
	t.Cleanup(func() { _ = g.store.Close() })
	return g
}

// open lets every waiting and future write through.
func (g *gatedTarget) open() { close(g.hold) }

// step lets exactly one waiting write through and leaves the gate shut.
//
// The channel is unbuffered, so this returns only once a write has taken the
// token, which is what makes the caller's next line true rather than merely
// likely. It therefore requires a write to be waiting inside the target: called
// with none, it is a test that hangs rather than a test that lies.
func (g *gatedTarget) step() { g.hold <- struct{}{} }

func (g *gatedTarget) Set(ctx context.Context, key string, value []byte) error {
	<-g.hold
	if key != "" && key == g.failKey {
		return errTargetRefused
	}
	g.append("set " + key + "=" + string(value))
	return g.store.Set(ctx, key, value)
}

func (g *gatedTarget) Delete(ctx context.Context, key string) error {
	<-g.hold
	g.append("del " + key)
	return g.store.Delete(ctx, key)
}

func (g *gatedTarget) append(entry string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.log = append(g.log, entry)
}

// applied returns what the target was actually asked to do, in order.
func (g *gatedTarget) applied() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.log)
}

func (g *gatedTarget) value(t *testing.T, key string) (string, bool) {
	t.Helper()
	v, ok, err := g.store.Get(testutil.CleanupContext(t), key)
	if err != nil {
		t.Fatalf("reading %q back: %v", key, err)
	}
	return string(v), ok
}

func writerConfig(depth int, whenFull memory.QueueFullPolicy) memory.Config {
	return memory.Config{Writer: memory.WriterConfig{QueueDepth: depth, WhenFull: whenFull}}
}

// coalescingConfig is writerConfig with the option under test switched on, so
// that every test below says in its first two lines which of the two modes it
// is about and no test gets one of them by accident.
func coalescingConfig(depth int, whenFull memory.QueueFullPolicy) memory.Config {
	cfg := writerConfig(depth, whenFull)
	cfg.Writer.Coalescing = true
	return cfg
}

func mustWrite(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("write: %v", err)
	}
}

// The option is reachable from every public constructor that has a queue to put
// it in, and it merges when it gets there.
//
// This is the test the last round did not have. Coalescing was implemented in
// the managed writer, tested against it through [memory.NewWriter], documented
// as a store option, and refused by [memory.Config.Validate] for every engine
// at every queue depth, so the two store constructors panicked on the only
// configuration that would have used it. A working feature behind a message
// saying it does not exist is worse than either an unimplemented one or an
// unwired one, because the message is what a caller believes.
//
// The proof that it merges is that a burst to one key does not fill the queue.
// A place is claimed per waiting key when writes coalesce, so one key can never
// need more than one place however long the burst is, and a rejecting queue two
// deep therefore refuses none of it. The same burst through the same queue with
// the option off claims a place per write and is refused, which is the half
// that says this test is measuring the option rather than the drain goroutine
// keeping up, and it is asserted rather than assumed below.
//
// It runs at the default configuration except for the queue, which is the
// option under test, and the rejecting policy, which is what turns a queue that
// filled into an answer rather than a wait.
func TestEveryPublicConstructorReachesACoalescingWriter(t *testing.T) {
	const burst = 20_000

	// Two deep rather than one, so that the arrival of the drain goroutine
	// cannot be what makes room: a coalescing queue needs one place for the one
	// key and has a spare it never uses.
	cfg := coalescingConfig(2, memory.QueueReject)

	// A burst to one key through w, reporting how many writes were refused for
	// want of room.
	rejected := func(t *testing.T, w *memory.Writer) int {
		t.Helper()
		ctx := testutil.CleanupContext(t)
		full := 0
		for i := range burst {
			err := w.SetString(ctx, "hot", strconv.Itoa(i))
			switch {
			case err == nil:
			case errors.Is(err, iqkvs.ErrCapacity):
				full++
			default:
				t.Fatalf("write %d: %v", i, err)
			}
		}
		return full
	}

	for _, c := range []struct {
		name  string
		build func(t *testing.T) *memory.Writer
	}{
		{"NewReadMostly", func(t *testing.T) *memory.Writer {
			s := memory.NewReadMostly(cfg)
			t.Cleanup(func() { _ = s.Close() })
			return s.Writer()
		}},
		{"NewBalanced", func(t *testing.T) *memory.Writer {
			s := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = s.Close() })
			return s.Writer()
		}},
		{"NewWriter", func(t *testing.T) *memory.Writer {
			w := memory.NewWriter(newGatedTarget(t, false), cfg)
			t.Cleanup(func() { _ = w.Close() })
			return w
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if full := rejected(t, c.build(t)); full != 0 {
				t.Errorf("a burst of %d writes to one key filled a coalescing queue %d times; "+
					"this writer is not merging", burst, full)
			}
		})
	}

	// The control. Without the option the same burst through the same queue
	// claims a place per write, so it is refused, which is what says the
	// assertion above is about coalescing and not about a fast target.
	t.Run("the same burst without the option", func(t *testing.T) {
		plain := writerConfig(2, memory.QueueReject)
		s := memory.NewBalanced(plain)
		t.Cleanup(func() { _ = s.Close() })
		if full := rejected(t, s.Writer()); full == 0 {
			t.Errorf("a burst of %d writes to one key never filled a queue two deep with "+
				"coalescing off, so the test above proves nothing", burst)
		}
	})
}
