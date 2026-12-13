package retry_test

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/retry"
)

// failsOnce fails its first batch read and its first append, and returns no
// slice with either failure.
type failsOnce struct {
	*kvtest.Fake
	batches, appends int
}

func (f *failsOnce) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *failsOnce) down(op iqkvs.Operation) error {
	return &iqkvs.OpError{Operation: op, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryImmediate, Err: iqkvs.ErrUnavailable}
}

func (f *failsOnce) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if f.batches++; f.batches == 1 {
		return nil, f.down(iqkvs.OpGetMany)
	}
	return f.Fake.GetMany(ctx, keys, dst)
}

func (f *failsOnce) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if f.appends++; f.appends == 1 {
		return nil, false, f.down(iqkvs.OpGet)
	}
	return f.Fake.Append(ctx, key, dst)
}

// TestARetriedReadKeepsWhatTheCallerHad is a failed attempt that returned no
// slice: the next attempt sliced that nil, and panicked.
func TestARetriedReadKeepsWhatTheCallerHad(t *testing.T) {
	ctx := t.Context()
	fake := &failsOnce{Fake: kvtest.NewFake(kvtest.FakeOptions{})}
	if err := fake.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	store := retry.Wrap(fake, retry.Backoff(time.Microsecond, time.Millisecond))

	got, err := store.GetMany(ctx, []string{"k"}, []iqkvs.GetResult{{Key: "earlier"}})
	if err != nil || len(got) != 2 || got[0].Key != "earlier" || string(got[1].Value) != "v" {
		t.Errorf("GetMany returned %v, %v", got, err)
	}
	if b, found, err := store.Append(ctx, "k", []byte("earlier ")); err != nil || !found || string(b) != "earlier v" {
		t.Errorf("Append returned %q, %v, %v", b, found, err)
	}
}
