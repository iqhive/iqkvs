package prometheus_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvprom "github.com/iqhive/iqkvs/middleware/prometheus"
)

// gathered renders everything a registry holds as one string of names, label
// keys and label values.
//
// Label values and not just names, because the rule this package is held to is
// about what reaches a label rather than about which labels exist.
func gathered(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gathering: %v", err)
	}
	var b strings.Builder
	for _, f := range families {
		b.WriteString(f.GetName())
		b.WriteString("\n")
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				b.WriteString("  ")
				b.WriteString(l.GetName())
				b.WriteString("=")
				b.WriteString(l.GetValue())
				b.WriteString("\n")
			}
		}
	}
	return b.String()
}

// valueOf finds a counter's value by name and by one label value.
func valueOf(t *testing.T, reg *prometheus.Registry, name, label string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gathering: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			matched := label == ""
			for _, l := range m.GetLabel() {
				if l.GetValue() == label {
					matched = true
				}
			}
			if !matched {
				continue
			}
			switch {
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				return m.GetGauge().GetValue()
			case m.GetHistogram() != nil:
				return float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return -1
}

// TestTheMetricsSectionThirteenNamesArePublished.
func TestTheMetricsSectionThirteenNamesArePublished(t *testing.T) {
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	store, err := kvprom.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), reg)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}

	if err := store.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if _, _, err := store.Get(ctx, "absent"); err != nil {
		t.Fatalf("reading an absent key: %v", err)
	}

	published := gathered(t, reg)
	for _, want := range []string{
		"iqkvs_operations_total",
		"iqkvs_operation_duration_seconds",
		"iqkvs_request_bytes_total",
		"iqkvs_response_bytes_total",
		"iqkvs_entries",
		"iqkvs_evicted_total",
		"iqkvs_expired_total",
		"operation=get",
		"operation=set",
		"result=ok",
		"result=miss",
	} {
		if !strings.Contains(published, want) {
			t.Errorf("the registry does not publish %q:\n%s", want, published)
		}
	}
	if got := valueOf(t, reg, "iqkvs_request_bytes_total", "set"); got != 5 {
		t.Errorf("the request bytes counter reports %v for one five-byte write", got)
	}
}

// TestTheBatchMetricsCountKeysRatherThanCalls.
func TestTheBatchMetricsCountKeysRatherThanCalls(t *testing.T) {
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	store, err := kvprom.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), reg)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	bw, ok := iqkvs.FeaturesOf(store).BatchWriter()
	if !ok {
		t.Fatal("the wrapper did not forward the batch writer")
	}
	if err := bw.SetMany(ctx, []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")},
		{Key: "b", Value: []byte("2")},
		{Key: "c", Value: []byte("3")},
	}); err != nil {
		t.Fatalf("writing a batch: %v", err)
	}
	if got := valueOf(t, reg, "iqkvs_batch_size", "set_many"); got != 1 {
		t.Errorf("the batch size histogram recorded %v observations for one batch", got)
	}
	if got := valueOf(t, reg, "iqkvs_request_bytes_total", "set_many"); got != 3 {
		t.Errorf("the request bytes counter reports %v for a batch of three one-byte values", got)
	}
}

// TestNoKeyIsALabelWithoutASanitizer is the telemetry contract's rule made structural, and
// the stakes here are higher than in the logging wrapper: a key as a label
// value is a new time series per key, which is how a metrics backend is brought
// down rather than merely made noisy.
func TestNoKeyIsALabelWithoutASanitizer(t *testing.T) {
	ctx := t.Context()
	const key = "a-key-that-must-not-be-a-label"

	reg := prometheus.NewRegistry()
	store, err := kvprom.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), reg)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	if err := store.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if strings.Contains(gathered(t, reg), key) {
		t.Errorf("the key reached a label with no sanitizer configured:\n%s", gathered(t, reg))
	}

	withKeys := prometheus.NewRegistry()
	keyed, err := kvprom.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), withKeys,
		kvprom.WithKeySanitizer(func(string) string { return "bucket" }))
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	if err := keyed.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	published := gathered(t, withKeys)
	if !strings.Contains(published, "key=bucket") {
		t.Errorf("the sanitized key did not reach a label:\n%s", published)
	}
	if strings.Contains(published, key) {
		t.Errorf("the key itself reached a label:\n%s", published)
	}
}

// TestNoValueAndNoErrorTextReachesALabel is the rest of the telemetry contract's forbidden
// four, and the error is the one that looks harmless: its text is unbounded and
// would make a time series per distinct failure.
func TestNoValueAndNoErrorTextReachesALabel(t *testing.T) {
	ctx := t.Context()
	const password = "hunter2-and-then-some"
	const address = "redis://app:" + password + "@cache.internal:6379/0"
	const value = "a-value-that-must-not-be-a-label"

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

	reg := prometheus.NewRegistry()
	store, err := kvprom.Wrap(leaky, reg)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	_ = store.Set(ctx, "k", []byte(value))
	_, _, _ = store.Get(ctx, "k")

	published := gathered(t, reg)
	if !strings.Contains(published, "result=error") {
		t.Fatalf("no failure was recorded, so this case decides nothing:\n%s", published)
	}
	kvtest.AssertNoSecret(t, errors.New(published), password, address, value)
}

// TestARegistryIsRequiredOfNobody, because a library that installed a collector
// on a registry of its own would be deciding a program's telemetry for it.
func TestARegistryIsRequiredOfNobody(t *testing.T) {
	m, err := kvprom.New(nil)
	if err != nil {
		t.Fatalf("building with no registry: %v", err)
	}
	store := m.Wrap(kvtest.NewFake(kvtest.FakeOptions{}))
	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Errorf("an unregistered Metrics refused a write: %v", err)
	}
}

// TestOneMetricsInstrumentsSeveralStores, told apart by the driver label,
// because registering one set of collectors per store would make a program's
// metrics depend on how many stores it happened to open.
func TestOneMetricsInstrumentsSeveralStores(t *testing.T) {
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	m, err := kvprom.New(reg)
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	first := m.Wrap(kvtest.NewFake(kvtest.FakeOptions{}))
	second := m.Wrap(kvtest.NewFake(kvtest.FakeOptions{}))
	if err := first.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := second.Set(ctx, "b", []byte("2")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if got := valueOf(t, reg, "iqkvs_operations_total", "set"); got != 2 {
		t.Errorf("two writes through two stores counted %v", got)
	}
}

// TestRetriesAreCountedFromWhateverIsBelow is the one metric the telemetry contract names
// that no store and no wrapper but the retrying one can see.
func TestRetriesAreCountedFromWhateverIsBelow(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := kvprom.New(reg)
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	counter := &countingRetries{Store: kvtest.NewFake(kvtest.FakeOptions{}), n: 7}
	store := m.Wrap(counter)
	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if got := valueOf(t, reg, "iqkvs_retries_total", ""); got != 7 {
		t.Errorf("the retry counter reports %v for a wrapper that made seven", got)
	}
}

// countingRetries stands in for the retrying wrapper, which this module may not
// import: it is a sibling middleware and a dependency between two of them would
// make either one a dependency of the other's users.
type countingRetries struct {
	iqkvs.Store
	n uint64
}

func (c *countingRetries) Retries() uint64 { return c.n }

// TestConformance runs the suite over the wrapper.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		m, err := kvprom.New(nil)
		if err != nil {
			tb.Fatalf("building: %v", err)
		}
		return m.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	}, kvtest.WithClock(clock))
}

// TestNestings runs it under each of the four wrappers the driver report item 4 names.
func TestNestings(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "prometheus",
		Factory: func(tb testing.TB) iqkvs.Store {
			m, err := kvprom.New(nil)
			if err != nil {
				tb.Fatalf("building: %v", err)
			}
			return m.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}

// TestTheDescriptorAgreesWithTheMethods.
func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	for name, inner := range map[string]iqkvs.Store{
		"full": kvtest.NewFake(kvtest.FakeOptions{}),
		"withholding": kvtest.NewFake(kvtest.FakeOptions{
			Withhold: iqkvs.CapTxn | iqkvs.CapCounter | iqkvs.CapWatch | iqkvs.CapScan,
		}),
	} {
		t.Run(name, func(t *testing.T) {
			m, err := kvprom.New(nil)
			if err != nil {
				t.Fatalf("building: %v", err)
			}
			store := m.Wrap(inner)
			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Error(err)
			}
			if got, want := iqkvs.Inspect(store).Capabilities, iqkvs.Inspect(inner).Capabilities; got != want {
				t.Errorf("instrumentation changed the capabilities from %v to %v", want, got)
			}
		})
	}
}
