package loader_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/loader"
)

// slowLoad is a load the test holds between reading its source and returning.
type slowLoad struct {
	value   string
	found   bool
	err     error
	started chan struct{}
	release chan struct{}
}

func newSlowLoad(value string, found bool, err error) *slowLoad {
	return &slowLoad{value, found, err, make(chan struct{}), make(chan struct{})}
}

func (l *slowLoad) load(context.Context, string) ([]byte, bool, error) {
	close(l.started)
	<-l.release
	return []byte(l.value), l.found, l.err
}

// race starts a read that loads, makes write while the load is running, and
// returns once the load has finished.
func race(t *testing.T, s *loader.Store, l *slowLoad, write func() error) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = s.Get(context.Background(), "k")
	}()
	<-l.started
	if err := write(); err != nil {
		t.Errorf("the write that raced the load: %v", err)
	}
	close(l.release)
	<-done
}

// TestALoadIsNotKeptOverAWriteItOverlapped is a load that read its source
// before a write through the wrapper and finished after it. The store kept the
// older value with no expiry, so it was served for ever.
func TestALoadIsNotKeptOverAWriteItOverlapped(t *testing.T) {
	ctx := t.Context()
	for name, c := range map[string]struct {
		write func(*loader.Store) error
		want  string // empty for absent
	}{
		"Set":    {func(s *loader.Store) error { return s.Set(ctx, "k", []byte("new")) }, "new"},
		"Delete": {func(s *loader.Store) error { return s.Delete(ctx, "k") }, ""},
		"SetMany": {func(s *loader.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: "other"}, {Key: "k", Value: []byte("new")}})
		}, "new"},
		"DeleteMany":   {func(s *loader.Store) error { return s.DeleteMany(ctx, []string{"other", "k"}) }, ""},
		"Clear":        {func(s *loader.Store) error { return s.Clear(ctx) }, ""},
		"DeletePrefix": {func(s *loader.Store) error { return s.DeletePrefix(ctx, "k") }, ""},
		"Txn": {func(s *loader.Store) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set("k", []byte("new"), iqkvs.WriteOptions{}) })
		}, "new"},
		"another key": {func(s *loader.Store) error { return s.Set(ctx, "other", nil) }, "old"},
	} {
		t.Run(name, func(t *testing.T) {
			inner := kvtest.NewFake(kvtest.FakeOptions{})
			l := newSlowLoad("old", true, nil)
			s := loader.Wrap(inner, l.load)
			defer closeStore(t, s)
			race(t, s, l, func() error { return c.write(s) })

			got, found, err := inner.Get(ctx, "k")
			if err != nil || found != (c.want != "") || string(got) != c.want {
				t.Errorf("the store holds %q (found=%v, err=%v), want %q", got, found, err, c.want)
			}
		})
	}
}

// TestAMissIsNotRememberedOverAWrite is the same race with a load that found
// nothing: the write had cleared the negative cache, and the load then wrote
// the miss into it, hiding the value from the caller who had stored it.
func TestAMissIsNotRememberedOverAWrite(t *testing.T) {
	for name, failure := range map[string]error{"a miss": nil, "a failure": errors.New("the source is down")} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			l := newSlowLoad("", false, failure)
			s := loader.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), l.load,
				loader.WithNegativeCache(time.Hour), loader.WithFailureCache())
			defer closeStore(t, s)
			race(t, s, l, func() error { return s.Set(ctx, "k", []byte("mine")) })

			if got, found, err := s.Get(ctx, "k"); err != nil || !found || string(got) != "mine" {
				t.Errorf("the caller's own write reads as %q (found=%v, err=%v)", got, found, err)
			}
		})
	}
}

// TestACallerGivingUpIsNotAFailedLoad is one caller's cancellation, remembered
// as the load having failed while the load went on to store its value.
func TestACallerGivingUpIsNotAFailedLoad(t *testing.T) {
	l := newSlowLoad("v", true, nil)
	s := loader.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), l.load,
		loader.WithNegativeCache(time.Hour), loader.WithFailureCache())
	defer closeStore(t, s)

	ctx, cancel := context.WithCancel(t.Context())
	gaveUp := make(chan error, 1)
	go func() {
		_, _, err := s.Get(ctx, "k")
		gaveUp <- err
	}()
	<-l.started
	cancel()
	if err := <-gaveUp; !errors.Is(err, context.Canceled) {
		t.Fatalf("the caller that gave up got %v", err)
	}
	close(l.release)
	if got, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(got) != "v" {
		t.Errorf("another caller got %q (found=%v, err=%v)", got, found, err)
	}
}

// missesThenWrites is a store whose first read finds nothing and is overtaken
// by a write before the reader can act on that.
type missesThenWrites struct {
	*kvtest.Fake
	write func()
}

func (m *missesThenWrites) Get(ctx context.Context, key string) ([]byte, bool, error) {
	value, found, err := m.Fake.Get(ctx, key)
	if write := m.write; write != nil {
		m.write = nil
		write()
	}
	return value, found, err
}

// TestAWriteBetweenTheMissAndTheLoadIsSeen is the gap before the load is there
// for a write to notice.
func TestAWriteBetweenTheMissAndTheLoadIsSeen(t *testing.T) {
	ctx := t.Context()
	inner := &missesThenWrites{Fake: kvtest.NewFake(kvtest.FakeOptions{})}
	s := loader.Wrap(inner, func(context.Context, string) ([]byte, bool, error) { return []byte("old"), true, nil })
	defer closeStore(t, s)
	inner.write = func() {
		if err := s.Set(ctx, "k", []byte("new")); err != nil {
			t.Error(err)
		}
	}
	if got, _, err := s.Get(ctx, "k"); err != nil || string(got) != "new" {
		t.Errorf("the read returned %q, %v", got, err)
	}
	if got, _, _ := inner.Fake.Get(ctx, "k"); string(got) != "new" {
		t.Errorf("the load replaced the write with %q", got)
	}
}

// holdsSets is a store whose first Set waits for the test, after which the
// rest go straight through.
type holdsSets struct {
	*kvtest.Fake
	entered, release chan struct{}
	held             bool
}

func (h *holdsSets) Set(ctx context.Context, key string, value []byte) error {
	if !h.held {
		h.held = true
		close(h.entered)
		<-h.release
	}
	return h.Fake.Set(ctx, key, value)
}

// TestAWriteWaitsForALoadBeingKept is a write that arrives while a load's value
// is on its way to the store, where the two could land in either order.
func TestAWriteWaitsForALoadBeingKept(t *testing.T) {
	ctx := t.Context()
	inner := &holdsSets{Fake: kvtest.NewFake(kvtest.FakeOptions{}), entered: make(chan struct{}), release: make(chan struct{})}
	s := loader.Wrap(inner, func(context.Context, string) ([]byte, bool, error) { return []byte("old"), true, nil })
	defer closeStore(t, s)

	read := make(chan struct{})
	go func() {
		defer close(read)
		_, _, _ = s.Get(ctx, "k")
	}()
	<-inner.entered

	impatient, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := s.Set(impatient, "k", []byte("never sent")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a write whose context ended while it waited returned %v", err)
	}

	wrote := make(chan error, 1)
	go func() { wrote <- s.Set(ctx, "k", []byte("new")) }()
	select {
	case err := <-wrote:
		t.Errorf("the write did not wait: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(inner.release)
	<-read
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	if got, _, _ := inner.Get(ctx, "k"); string(got) != "new" {
		t.Errorf("the store holds %q after the write returned", got)
	}
}

// TestAPanickingLoadReachesItsCallerAndCloseReturns is a load's own defect in a
// program that recovers each request.
func TestAPanickingLoadReachesItsCallerAndCloseReturns(t *testing.T) {
	ctx := t.Context()
	broken := true
	s := loader.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), func(context.Context, string) ([]byte, bool, error) {
		if broken {
			panic("a bug in one load")
		}
		return []byte("v"), true, nil
	})
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the caller had nothing to recover")
			}
		}()
		_, _, _ = s.Get(ctx, "k")
	}()
	broken = false
	if got, _, err := s.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Errorf("the key is unusable after the panic: %q, %v", got, err)
	}
	closeStore(t, s)
}
