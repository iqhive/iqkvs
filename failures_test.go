package iqkvs_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// failing fails every operation with err.
type failing struct{ err error }

func (f failing) Get(context.Context, string) ([]byte, bool, error) { return nil, false, f.err }
func (f failing) Set(context.Context, string, []byte) error         { return f.err }
func (f failing) Delete(context.Context, string) error              { return f.err }

// setFails reads normally and fails every write.
type setFails struct {
	*kvtest.Model
	err error
}

func (s setFails) Set(context.Context, string, []byte) error { return s.err }

// The helpers hand a store's failure back unchanged, and never as a value: a
// fallback returned beside a failed read would be a cache that silently stops
// caching.
func TestTheHelpersReturnTheStoresFailure(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	boom := errors.New("the backend refused")
	bad := failing{err: boom}

	if v, err := iqkvs.GetErr(ctx, bad, "k"); v != nil || !errors.Is(err, boom) {
		t.Errorf("GetErr = %q, %v", v, err)
	}
	if v, err := iqkvs.GetOr(ctx, bad, "k", []byte("fallback")); v != nil || !errors.Is(err, boom) {
		t.Errorf("GetOr over a failing store = %q, %v", v, err)
	}
	if v, err := iqkvs.GetOrSet(ctx, bad, "k", []byte("fallback")); v != nil || !errors.Is(err, boom) {
		t.Errorf("GetOrSet over a failing read = %q, %v", v, err)
	}

	model := kvtest.NewModel(kvtest.NewClock())
	t.Cleanup(func() { _ = model.Close() })
	if err := model.Set(ctx, "present", []byte("stored")); err != nil {
		t.Fatal(err)
	}
	if v, err := iqkvs.GetOr(ctx, model, "present", []byte("fallback")); err != nil || string(v) != "stored" {
		t.Errorf("GetOr of a present key = %q, %v", v, err)
	}
	if v, err := iqkvs.GetOrSet(ctx, model, "present", []byte("fallback")); err != nil || string(v) != "stored" {
		t.Errorf("GetOrSet of a present key = %q, %v", v, err)
	}
	if v, err := iqkvs.GetOrSet(ctx, setFails{Model: model, err: boom}, "absent", []byte("fallback")); v != nil ||
		!errors.Is(err, boom) {
		t.Errorf("GetOrSet whose write failed = %q, %v", v, err)
	}
}

// partialBatch answers a batch read with one key found and one failed.
type partialBatch struct{ failing }

func (partialBatch) GetMany(_ context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	for i, k := range keys {
		r := iqkvs.GetResult{Key: k}
		switch i {
		case 0:
			r.Value, r.Found = []byte("v"), true
		default:
			r.Err = errors.New("this key failed")
		}
		dst = append(dst, r)
	}
	return dst, nil
}

// A batch read in which some keys failed returns the ones that did not, and a
// batch error naming the positions that failed, marked partial because some
// succeeded. The whole call failing returns nothing.
func TestGetMapReportsAPartialBatch(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	got, err := iqkvs.GetMap(ctx, partialBatch{}, []string{"a", "b", "c"})
	if len(got) != 1 || string(got["a"]) != "v" {
		t.Errorf("GetMap returned %v", got)
	}
	var be *iqkvs.BatchError
	ok := errors.As(err, &be)
	if !ok || !be.Partial || !slices.Equal(be.Indexes, []int{1, 2}) {
		t.Errorf("GetMap's error is %#v", err)
	}

	boom := errors.New("the whole batch failed")
	if got, err := iqkvs.GetMap(ctx, wholeBatchFails{failing{err: boom}}, []string{"a"}); got != nil || !errors.Is(err, boom) {
		t.Errorf("GetMap over a failed batch = %v, %v", got, err)
	}
}

type wholeBatchFails struct{ failing }

func (w wholeBatchFails) GetMany(context.Context, []string, []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return nil, w.err
}

// casFails reads versions and fails every compare-and-swap.
type casFails struct {
	*kvtest.Model
	err error
}

func (c casFails) CompareAndSwap(context.Context, string, iqkvs.Version, []byte, iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	return false, iqkvs.Version{}, c.err
}

// versionFails fails every versioned read.
type versionFails struct {
	*kvtest.Model
	err error
}

func (v versionFails) GetVersioned(context.Context, string) (iqkvs.VersionedValue, bool, error) {
	return iqkvs.VersionedValue{}, false, v.err
}

// Update stops at the first failure, whichever of its three steps it comes
// from, and returns it: the read, the caller's function or the swap.
func TestUpdateReturnsTheFailureOfEachStep(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	boom := errors.New("refused")
	model := kvtest.NewModel(kvtest.NewClock())
	t.Cleanup(func() { _ = model.Close() })
	keep := func(v []byte, _ bool) ([]byte, error) { return v, nil }

	if err := iqkvs.Update(ctx, versionFails{Model: model, err: boom}, "k", keep, iqkvs.TxnOptions{}); !errors.Is(err, boom) {
		t.Errorf("a failed read: %v", err)
	}
	if err := iqkvs.Update(ctx, model, "k", func([]byte, bool) ([]byte, error) { return nil, boom },
		iqkvs.TxnOptions{}); !errors.Is(err, boom) {
		t.Errorf("a failed function: %v", err)
	}
	if err := iqkvs.Update(ctx, casFails{Model: model, err: boom}, "k", keep, iqkvs.TxnOptions{}); !errors.Is(err, boom) {
		t.Errorf("a failed swap: %v", err)
	}
}

// CollectKeys stops at its limit and at the first error, returning what it had
// gathered either way, and refuses a limit that is not positive.
func TestCollectKeysStopsAtTheLimitAndTheFirstError(t *testing.T) {
	boom := errors.New("the scan failed")
	seq := func(yield func(string, error) bool) {
		for _, k := range []string{"a", "b", "c"} {
			if !yield(k, nil) {
				return
			}
		}
		yield("", boom)
	}

	if got, err := iqkvs.CollectKeys(seq, 2); err != nil || !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("CollectKeys up to two = %v, %v", got, err)
	}
	if got, err := iqkvs.CollectKeys(seq, 10); !errors.Is(err, boom) || !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("CollectKeys past the end = %v, %v", got, err)
	}
	if _, err := iqkvs.CollectKeys(seq, 0); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("CollectKeys with no limit: %v", err)
	}
}

// Each requirement a store falls short of is named, including the ones it
// falls short of by saying nothing, which is not the same as meeting them.
func TestRequireNamesEveryShortfall(t *testing.T) {
	undeclared := failing{}
	err := iqkvs.Require(undeclared, iqkvs.Requirements{
		MinDurability: iqkvs.Fsynced,
		MinAtomicity:  iqkvs.SingleKey,
		NoEviction:    true,
	})
	unmet := unmetOf(t, err)
	for _, want := range []string{"durability is undeclared", "atomicity is undeclared", "retention is unknown"} {
		if !slices.ContainsFunc(unmet, func(s string) bool { return strings.Contains(s, want) }) {
			t.Errorf("Require did not say %q: %v", want, unmet)
		}
	}

	limited := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxKeyBytes: 16}})
	unmet = unmetOf(t, iqkvs.Require(limited, iqkvs.Requirements{MaxKeyBytes: 64}))
	if len(unmet) != 1 || !strings.Contains(unmet[0], "keys up to 16 bytes") {
		t.Errorf("a key limit short of the requirement: %v", unmet)
	}
}

func unmetOf(t *testing.T, err error) []string {
	t.Helper()
	var u interface {
		error
		Unmet() []string
	}
	ok := errors.As(err, &u)
	if !ok {
		t.Fatalf("Require returned %v, which does not list what is unmet", err)
	}
	return u.Unmet()
}

// A limit that is negative is refused even when the scan is unbounded, since
// a negative limit is a caller's mistake rather than a request for everything.
func TestANegativeScanLimitIsRefused(t *testing.T) {
	if err := (iqkvs.ScanOptions{Unbounded: true, Limit: -1}).Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a negative limit: %v", err)
	}
}

// A classification found in any branch of a joined error is found, and one in
// none of them is not, so a retrying caller neither retries an unclassified
// failure nor misses a classified one behind errors.Join.
func TestRetryabilityIsReadThroughAJoinedError(t *testing.T) {
	retryable := &iqkvs.OpError{
		Operation: iqkvs.OpGet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryBackoff,
		Err: errors.New("slow"),
	}
	if !iqkvs.IsRetryable(errors.Join(errors.New("context"), retryable)) {
		t.Error("a retryable failure behind errors.Join was not found")
	}
	if iqkvs.IsRetryable(errors.Join(errors.New("a"), errors.New("b"))) {
		t.Error("a joined error with no classification was called retryable")
	}
	odd := &iqkvs.OpError{Operation: iqkvs.OpGet, Retry: iqkvs.RetryClass(200), Err: errors.New("odd")}
	if iqkvs.IsRetryable(odd) {
		t.Error("a retry class nobody declared was called retryable")
	}
}

// deadlines records whether each forwarded call arrived with a deadline.
type deadlines struct {
	*kvtest.Model
	saw map[string]bool
}

func (d *deadlines) seen(ctx context.Context, name string) {
	_, ok := ctx.Deadline()
	d.saw[name] = ok
}

func (d *deadlines) GetString(ctx context.Context, key string) (string, bool, error) {
	d.seen(ctx, "GetString")
	return d.Model.GetString(ctx, key)
}

func (d *deadlines) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	d.seen(ctx, "Append")
	return d.Model.Append(ctx, key, dst)
}

func (d *deadlines) SetString(ctx context.Context, key, value string) error {
	d.seen(ctx, "SetString")
	return d.Model.SetString(ctx, key, value)
}

func (d *deadlines) Ping(ctx context.Context) error {
	d.seen(ctx, "Ping")
	return nil
}

// The allocation-aware reads, the string write and the ping get the timeout
// like every other call, and reach the store underneath.
func TestTheTimeoutReachesEveryForwardedCall(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := &deadlines{Model: kvtest.NewModel(kvtest.NewClock()), saw: map[string]bool{}}
	t.Cleanup(func() { _ = inner.Close() })
	s := iqkvs.WithTimeout(inner, time.Minute)

	if err := s.SetString(ctx, "k", "value"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.GetString(ctx, "k"); err != nil || !found || v != "value" {
		t.Errorf("GetString = %q, %v, %v", v, found, err)
	}
	if v, found, err := s.Append(ctx, "k", []byte("x-")); err != nil || !found || string(v) != "x-value" {
		t.Errorf("Append = %q, %v, %v", v, found, err)
	}
	if err := s.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"SetString", "GetString", "Append", "Ping"} {
		if !inner.saw[name] {
			t.Errorf("%s reached the store without a deadline", name)
		}
	}
	if s.Stats() != inner.Stats() {
		t.Error("Stats is not the store's own")
	}
}

// A constructor handed nothing to wrap, or an expiry that is not one, says so
// at once rather than building a store that fails later.
func TestTheWrapperConstructorsRefuseWhatTheyCannotWrap(t *testing.T) {
	for name, build := range map[string]func(){
		"WithTimeout without a store":   func() { iqkvs.WithTimeout(nil, time.Second) },
		"WithTimeout without a timeout": func() { iqkvs.WithTimeout(failing{}, 0) },
		"DefaultTTL without a store":    func() { _, _ = iqkvs.DefaultTTL(nil, time.Second) },
		"MapKeys without a store":       func() { iqkvs.MapKeys(nil, nil) },
		"MapKeys without a mapper":      func() { iqkvs.MapKeys(failing{}, nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			build()
		}()
	}
	if _, err := iqkvs.DefaultTTL(kvtest.NewFake(kvtest.FakeOptions{}), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("DefaultTTL with a negative expiry: %v", err)
	}
}
