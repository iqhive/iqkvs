package slog_test

import (
	"context"
	"errors"
	stdslog "log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	kvslog "github.com/iqhive/iqkvs/middleware/slog"
)

// capturing keeps every record a logger writes, so that a test can read the
// attributes rather than the formatted line.
//
// Reading the formatted line would answer a different question: this package's
// rule is about what reaches an attribute, and a handler that dropped an
// attribute while rendering it would make a broken test pass.
type capturing struct {
	mu      sync.Mutex
	records []stdslog.Record
	level   stdslog.Level
}

func (c *capturing) Enabled(_ context.Context, l stdslog.Level) bool { return l >= c.level }

func (c *capturing) Handle(_ context.Context, r stdslog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, r.Clone())
	return nil
}

func (c *capturing) WithAttrs([]stdslog.Attr) stdslog.Handler { return c }
func (c *capturing) WithGroup(string) stdslog.Handler         { return c }

// text is everything the handler captured, keys and values together.
func (c *capturing) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var b strings.Builder
	for _, r := range c.records {
		b.WriteString(r.Message)
		r.Attrs(func(a stdslog.Attr) bool {
			b.WriteString(" ")
			b.WriteString(a.Key)
			b.WriteString("=")
			b.WriteString(a.Value.String())
			return true
		})
		b.WriteString("\n")
	}
	return b.String()
}

// count is how many records were captured.
func (c *capturing) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.records)
}

// TestEveryOperationIsLogged, with the attributes this package documents.
func TestEveryOperationIsLogged(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	h := &capturing{level: stdslog.LevelDebug}
	store := kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), stdslog.New(h))

	if err := store.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if _, _, err := store.Get(ctx, "absent"); err != nil {
		t.Fatalf("reading an absent key: %v", err)
	}

	if n := h.count(); n != 3 {
		t.Fatalf("three operations produced %d records", n)
	}
	logged := h.text()
	for _, want := range []string{"operation=set", "operation=get", "result=ok", "result=miss", "bytes_in=5", "driver="} {
		if !strings.Contains(logged, want) {
			t.Errorf("the records do not contain %q:\n%s", want, logged)
		}
	}
}

// TestNothingIsLoggedBelowTheLevel, which is what makes the default cost of
// this wrapper a level comparison rather than an attribute list.
func TestNothingIsLoggedBelowTheLevel(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	h := &capturing{level: stdslog.LevelInfo}
	store := kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), stdslog.New(h))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if n := h.count(); n != 0 {
		t.Errorf("%d records were written at a level the handler is not enabled for", n)
	}
}

// TestNoKeyIsLoggedWithoutASanitizer is the telemetry contract's rule made structural.
func TestNoKeyIsLoggedWithoutASanitizer(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const key = "a-key-that-must-not-be-logged"

	h := &capturing{level: stdslog.LevelDebug}
	store := kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), stdslog.New(h))
	if err := store.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if strings.Contains(h.text(), key) {
		t.Errorf("the key reached a record with no sanitizer configured:\n%s", h.text())
	}

	// And with one, it is the sanitizer's output that appears and not the key.
	sanitized := &capturing{level: stdslog.LevelDebug}
	withSanitizer := kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), stdslog.New(sanitized),
		kvslog.WithKeySanitizer(func(string) string { return "redacted" }))
	if err := withSanitizer.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	logged := sanitized.text()
	if !strings.Contains(logged, "key=redacted") {
		t.Errorf("the sanitized key did not reach a record:\n%s", logged)
	}
	if strings.Contains(logged, key) {
		t.Errorf("the key itself reached a record:\n%s", logged)
	}
}

// TestNoValueIsEverLogged, whatever is configured.
func TestNoValueIsEverLogged(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const value = "a-value-that-must-not-be-logged"

	h := &capturing{level: stdslog.LevelDebug}
	store := kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), stdslog.New(h),
		kvslog.WithKeySanitizer(func(k string) string { return k }),
		kvslog.WithErrorText(),
	)
	if err := store.Set(ctx, "k", []byte(value)); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if strings.Contains(h.text(), value) {
		t.Errorf("a value reached a record:\n%s", h.text())
	}
}

// TestAConnectionStringInAnErrorDoesNotReachARecord is the telemetry contract's threat
// pointed at this wrapper, which is one of the two places the design
// names as creating the threat rather than defending against it.
func TestAConnectionStringInAnErrorDoesNotReachARecord(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const password = "hunter2-and-then-some"
	const address = "redis://app:" + password + "@cache.internal:6379/0"

	leaky := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:             1,
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "leaky", Kind: iqkvs.KindNotAvailable,
				Retry: iqkvs.RetryBackoff,
				Err:   errors.New("dial " + address + ": connection refused"),
			}
		},
	})

	h := &capturing{level: stdslog.LevelDebug}
	store := kvslog.Wrap(leaky, stdslog.New(h))

	_ = store.Set(ctx, "k", []byte("v"))
	_, _, _ = store.Get(ctx, "k")
	_ = store.Delete(ctx, "k")

	if h.count() == 0 {
		t.Fatal("nothing was logged, so this case decides nothing")
	}
	kvtest.AssertNoSecret(t, errors.New(h.text()), password, address)
	// And the classification did reach it, which is what makes the default
	// useful rather than merely safe.
	if !strings.Contains(h.text(), "kind=") {
		t.Errorf("no classification reached a record:\n%s", h.text())
	}
}

// TestTheErrorTextIsOptInAndThenPrinted records the other half of that
// decision: a caller who has read the option's documentation and turned it on
// gets the text, and this is what they get.
func TestTheErrorTextIsOptInAndThenPrinted(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	sentinel := "the-backend-said-this"
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:             2,
		DefaultErrorRate: 1,
		Error:            errors.New(sentinel),
	})

	h := &capturing{level: stdslog.LevelDebug}
	store := kvslog.Wrap(faulty, stdslog.New(h), kvslog.WithErrorText())
	_ = store.Set(ctx, "k", []byte("v"))

	if !strings.Contains(h.text(), sentinel) {
		t.Errorf("the error text did not reach a record although it was asked for:\n%s", h.text())
	}
}

// TestConformance runs the suite over the wrapper, with the logger writing
// nowhere, because what is being decided is that instrumentation changes no
// behaviour.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			stdslog.New(&capturing{level: stdslog.LevelError}))
	}, kvtest.WithClock(clock))
}

// TestNestings runs it under each of the four wrappers the driver report item 4 names.
func TestNestings(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "slog",
		Factory: func(tb testing.TB) iqkvs.Store {
			return kvslog.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
				stdslog.New(&capturing{level: stdslog.LevelError}))
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}

// TestTheDescriptorAgreesWithTheMethods, because a wrapper that embedded the
// store would advertise every capability it has and forward the ones somebody
// wrote a method for.
func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	for name, inner := range map[string]iqkvs.Store{
		"full": kvtest.NewFake(kvtest.FakeOptions{}),
		"withholding": kvtest.NewFake(kvtest.FakeOptions{
			Withhold: iqkvs.CapTxn | iqkvs.CapCounter | iqkvs.CapWatch | iqkvs.CapScan,
		}),
	} {
		t.Run(name, func(t *testing.T) {
			store := kvslog.Wrap(inner, stdslog.New(&capturing{level: stdslog.LevelError}))
			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Error(err)
			}
			if got, want := iqkvs.Inspect(store).Capabilities, iqkvs.Inspect(inner).Capabilities; got != want {
				t.Errorf("instrumentation changed the capabilities from %v to %v", want, got)
			}
		})
	}
}
