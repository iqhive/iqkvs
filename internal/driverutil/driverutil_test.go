package driverutil_test

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The distinction this makes is the reason it exists: a write that may have
// been applied must never be retried automatically.
func TestClassificationOfTransportErrors(t *testing.T) {
	cases := []struct {
		name          string
		err           error
		isWrite, sent bool
		wantKind      iqkvs.ErrorKind
		wantAmbiguous bool
		wantRetryable bool
	}{
		{
			name: "read timeout", err: context.DeadlineExceeded,
			isWrite: false, sent: true,
			wantKind: iqkvs.KindTimeout, wantAmbiguous: false, wantRetryable: true,
		},
		{
			name: "write that never left", err: io.EOF,
			isWrite: true, sent: false,
			// The request was not sent, so it certainly did not happen.
			wantKind: iqkvs.KindNotAvailable, wantAmbiguous: false, wantRetryable: true,
		},
		{
			name: "write lost in flight", err: io.ErrUnexpectedEOF,
			isWrite: true, sent: true,
			// Nobody knows whether the backend applied it.
			wantKind: iqkvs.KindNotAvailable, wantAmbiguous: true, wantRetryable: false,
		},
		{
			name: "write timeout after sending", err: context.DeadlineExceeded,
			isWrite: true, sent: true,
			wantKind: iqkvs.KindTimeout, wantAmbiguous: true, wantRetryable: false,
		},
		{
			name: "cancelled by the caller", err: context.Canceled,
			isWrite: true, sent: true,
			wantKind: iqkvs.KindTimeout, wantAmbiguous: true, wantRetryable: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cl := driverutil.Classify(c.err, c.isWrite, c.sent)
			err := driverutil.Wrap(iqkvs.OpSet, "test", c.err, cl)

			if cl.Kind != c.wantKind {
				t.Errorf("Kind = %v, want %v", cl.Kind, c.wantKind)
			}
			if iqkvs.IsAmbiguous(err) != c.wantAmbiguous {
				t.Errorf("IsAmbiguous = %v, want %v", iqkvs.IsAmbiguous(err), c.wantAmbiguous)
			}
			if iqkvs.IsRetryable(err) != c.wantRetryable {
				t.Errorf("IsRetryable = %v, want %v", iqkvs.IsRetryable(err), c.wantRetryable)
			}
		})
	}
}

func TestClassifyNetworkErrors(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	cl := driverutil.Classify(refused, true, false)
	if cl.Kind != iqkvs.KindNotAvailable {
		t.Errorf("Kind = %v", cl.Kind)
	}
	if cl.Ambiguous {
		t.Error("a connection that was never established cannot have applied a write")
	}
}

// An unrecognised error gets no classification, because guessing one produces a
// retry class that callers act on.
func TestUnrecognisedErrorsAreUnknown(t *testing.T) {
	cl := driverutil.Classify(errors.New("something specific to a backend"), true, true)
	if cl.Kind != iqkvs.KindUnknown {
		t.Errorf("Kind = %v, want unknown", cl.Kind)
	}
	if cl.Retry != iqkvs.RetryNever {
		t.Errorf("Retry = %v; an unclassified error must not invite a retry", cl.Retry)
	}
}

func TestWrapPreservesTheBackendError(t *testing.T) {
	type backendError struct{ error }
	native := backendError{errors.New("WRONGTYPE")}

	err := driverutil.Wrap(iqkvs.OpGet, "redis", native, driverutil.Classification{Kind: iqkvs.KindInvalid})
	if !errors.As(err, new(backendError)) {
		t.Error("the backend's own error is not reachable")
	}
	if driverutil.Wrap(iqkvs.OpGet, "redis", nil, driverutil.Classification{}) != nil {
		t.Error("a nil error was wrapped")
	}
}

// Rounding up, always: a key that disappears early is data loss, one that
// lingers is untidiness.
func TestExpiriesRoundUp(t *testing.T) {
	for _, c := range []struct {
		ttl, resolution, want time.Duration
	}{
		{1500 * time.Millisecond, time.Second, 2 * time.Second},
		{time.Second, time.Second, time.Second},
		{time.Nanosecond, time.Second, time.Second},
		{0, time.Second, 0},
		// The longest duration is not a whole number of seconds, and the next
		// second after it is not a duration.
		{math.MaxInt64, time.Second, math.MaxInt64},
		{math.MaxInt64 - 1, time.Second, math.MaxInt64},
		{math.MaxInt64 / time.Second * time.Second, time.Second, math.MaxInt64 / time.Second * time.Second},
		{time.Second, math.MaxInt64, math.MaxInt64},
	} {
		if got := driverutil.RoundUpTTL(c.ttl, c.resolution); got != c.want {
			t.Errorf("RoundUpTTL(%v, %v) = %v, want %v", c.ttl, c.resolution, got, c.want)
		}
	}

	// A positive expiry never becomes zero, because zero means something
	// different on every backend and none of those meanings is "very soon".
	if got := driverutil.TTLSeconds(time.Millisecond); got != 1 {
		t.Errorf("TTLSeconds(1ms) = %d, want 1", got)
	}
	if got := driverutil.TTLMilliseconds(time.Microsecond); got != 1 {
		t.Errorf("TTLMilliseconds(1µs) = %d, want 1", got)
	}
}

// Below the boundary memcached reads seconds from now; at or above it, an
// absolute time. Getting it wrong deletes data immediately and silently.
func TestMemcachedExpiryBoundary(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)

	if got := driverutil.MemcachedExpiry(time.Hour, now); got != 3600 {
		t.Errorf("an hour became %d, want 3600 seconds from now", got)
	}

	long := 31 * 24 * time.Hour
	got := driverutil.MemcachedExpiry(long, now)
	if got < now.Unix() {
		t.Errorf("an expiry past the boundary became %d, which is in the past and means immediate deletion", got)
	}
	if want := now.Add(long).Unix(); got != want {
		t.Errorf("got %d, want the absolute time %d", got, want)
	}

	// Exactly at the boundary must use the absolute form, since the relative
	// interpretation stops there.
	atBoundary := time.Duration(driverutil.MemcachedRelativeLimit) * time.Second
	if got := driverutil.MemcachedExpiry(atBoundary, now); got < now.Unix() {
		t.Errorf("the boundary value became %d, which is in the past", got)
	}

	// A clock read part of the way into a second rounds the absolute time up,
	// because a Unix time is whole seconds and the one below the deadline is
	// before it.
	for _, nanos := range []int64{1, 500_000_000, 999_999_999} {
		late := time.Unix(now.Unix(), nanos)
		if got, want := driverutil.MemcachedExpiry(long, late), late.Add(long).Unix()+1; got != want {
			t.Errorf("an expiry past the boundary from %v became %d, want %d, the second after the deadline", late, got, want)
		}
	}
}

// The longest expiry rounds up to a second that is past the longest duration,
// and the sum of it and the clock has to be made somewhere that holds it: the
// wrapped one was a negative number, which memcached reads as already expired.
func TestMemcachedExpiryHoldsTheLongestExpiry(t *testing.T) {
	const seconds = math.MaxInt64/int64(time.Second) + 1
	now := time.Unix(1_800_000_000, 0)
	for _, ttl := range []time.Duration{math.MaxInt64, math.MaxInt64 - 1} {
		if got, want := driverutil.MemcachedExpiry(ttl, now), now.Unix()+seconds; got != want {
			t.Errorf("MemcachedExpiry(%d) = %d, want %d", ttl, got, want)
		}
	}
}

// Canonical decimal text only, because a value that does not round-trip changes
// the first time it is incremented.
func TestCounterEncoding(t *testing.T) {
	for _, v := range []int64{0, 1, -1, 9223372036854775807, -9223372036854775808} {
		encoded := driverutil.FormatCounter(v)
		got, err := driverutil.ParseCounter(encoded)
		if err != nil || got != v {
			t.Errorf("round trip of %d gave %d, %v", v, got, err)
		}
	}

	for _, bad := range []string{"", "007", "+7", " 7", "7 ", "seven", "7.0", "0x7"} {
		if _, err := driverutil.ParseCounter([]byte(bad)); !errors.Is(err, iqkvs.ErrNotAnInteger) {
			t.Errorf("ParseCounter(%q) = %v, want ErrNotAnInteger", bad, err)
		}
	}
}

// Wrapping would turn a very large counter into a very negative one, which is
// noticed a long time later.
func TestCounterOverflowIsReported(t *testing.T) {
	const maxInt64 = 9223372036854775807
	if _, err := driverutil.AddChecked(maxInt64, 1); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("overflow gave %v", err)
	}
	if _, err := driverutil.AddChecked(-maxInt64-1, -1); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("underflow gave %v", err)
	}
	if got, err := driverutil.AddChecked(maxInt64, -1); err != nil || got != maxInt64-1 {
		t.Errorf("a valid addition gave %d, %v", got, err)
	}
}

func TestKeyValidation(t *testing.T) {
	limits := iqkvs.Limits{MaxKeyBytes: 10, MaxValueBytes: 20}

	if err := driverutil.ValidateKey(iqkvs.OpSet, "d", "short", limits, false); err != nil {
		t.Errorf("a valid key was rejected: %v", err)
	}
	if err := driverutil.ValidateKey(iqkvs.OpSet, "d", "", limits, false); !errors.Is(err, iqkvs.ErrInvalidKey) {
		t.Errorf("an empty key gave %v", err)
	}
	if err := driverutil.ValidateKey(iqkvs.OpSet, "d", "", limits, true); err != nil {
		t.Errorf("an empty key was rejected by a backend that permits it: %v", err)
	}
	if err := driverutil.ValidateKey(iqkvs.OpSet, "d", strings.Repeat("k", 11), limits, false); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("an oversized key gave %v", err)
	}
	if err := driverutil.ValidateValue(iqkvs.OpSet, "d", make([]byte, 21), limits); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("an oversized value gave %v", err)
	}
}

func TestKeyEncoders(t *testing.T) {
	b64 := driverutil.Base64URLKeys()
	for _, key := range []string{"", "simple", "with space", "with/slash", "\x00\xff"} {
		encoded := b64.Encode(key)
		if strings.ContainsAny(encoded, " /+") {
			t.Errorf("the encoding of %q contains a character strict backends reject: %q", key, encoded)
		}
		got, ok := b64.Decode(encoded)
		if !ok || got != key {
			t.Errorf("round trip of %q gave %q, %v", key, got, ok)
		}
	}
	if !b64.Reversible() {
		t.Error("base64 should be reversible, so enumeration keeps working")
	}

	// A one-way encoder costs the store its enumeration, and says so.
	hashed := driverutil.SHA256Keys(8)
	long := strings.Repeat("k", 1000)
	encoded := hashed.Encode(long)
	if len(encoded) > 100 {
		t.Errorf("a hashed key is %d bytes; the point is that every key is short", len(encoded))
	}
	if !strings.HasPrefix(encoded, long[:8]) {
		t.Errorf("the readable prefix is missing: %q", encoded)
	}
	if _, ok := hashed.Decode(encoded); ok {
		t.Error("a hash reported itself reversible")
	}
	if hashed.Reversible() {
		t.Error("a hash must declare itself one-way, or the store will offer an enumeration it cannot perform")
	}
}

func TestChunking(t *testing.T) {
	if got := driverutil.Chunk(0, 10); got != nil {
		t.Errorf("an empty batch produced %v", got)
	}
	if got := driverutil.Chunk(5, 0); len(got) != 1 || got[0] != [2]int{0, 5} {
		t.Errorf("no limit should produce one chunk, got %v", got)
	}
	got := driverutil.Chunk(25, 10)
	if len(got) != 3 || got[0] != [2]int{0, 10} || got[2] != [2]int{20, 25} {
		t.Errorf("Chunk(25, 10) = %v", got)
	}
}

// A batch reply that has lost or reordered an item attributes one key's value
// to another, which is a correctness problem rather than a formatting one.
func TestResultAlignmentIsChecked(t *testing.T) {
	keys := []string{"a", "b", "c"}
	aligned := []iqkvs.GetResult{{Key: "a"}, {Key: "b"}, {Key: "c"}}
	if !driverutil.AlignResults(keys, aligned) {
		t.Error("an aligned reply was rejected")
	}
	reordered := []iqkvs.GetResult{{Key: "a"}, {Key: "c"}, {Key: "b"}}
	if driverutil.AlignResults(keys, reordered) {
		t.Error("a reordered reply was accepted")
	}
	if driverutil.AlignResults(keys, aligned[:2]) {
		t.Error("a short reply was accepted")
	}
}

func TestBatchErrorsNamePositions(t *testing.T) {
	errs := []error{nil, errors.New("failed"), nil, errors.New("also failed")}
	err := driverutil.CollectBatchErrors(errs)

	var batchErr *iqkvs.BatchError
	ok := errors.As(err, &batchErr)
	if !ok {
		t.Fatalf("err = %v", err)
	}
	if len(batchErr.Indexes) != 2 || batchErr.Indexes[0] != 1 || batchErr.Indexes[1] != 3 {
		t.Errorf("Indexes = %v", batchErr.Indexes)
	}
	if !batchErr.Partial {
		t.Error("a batch with successes was not reported as partial")
	}
	if driverutil.CollectBatchErrors([]error{nil, nil}) != nil {
		t.Error("a batch that wholly succeeded produced an error")
	}
}

// Open returns a usable store or an error, never a store that fails later.
func TestHealthCheck(t *testing.T) {
	ctx := t.Context()

	if err := driverutil.HealthCheck(ctx, "d", driverutil.HealthConfig{}, func(context.Context) error { return nil }); err != nil {
		t.Errorf("a healthy backend gave %v", err)
	}

	err := driverutil.HealthCheck(ctx, "d", driverutil.HealthConfig{},
		func(context.Context) error { return io.EOF })
	if err == nil {
		t.Fatal("an unreachable backend produced no error")
	}
	if !errors.Is(err, io.EOF) {
		t.Errorf("the underlying failure is not reachable: %v", err)
	}

	// It is one bounded check, not a retry loop: a driver that retried here
	// would turn a five-second startup into an indefinite one.
	start := time.Now()
	err = driverutil.HealthCheck(ctx, "d", driverutil.HealthConfig{Timeout: 20 * time.Millisecond},
		func(c context.Context) error { <-c.Done(); return c.Err() })
	if err == nil {
		t.Error("a backend that never answers produced no error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("the check took %v; it is meant to be bounded", elapsed)
	}

	if err := driverutil.HealthCheck(ctx, "d", driverutil.HealthConfig{Disabled: true},
		func(context.Context) error { return io.EOF }); err != nil {
		t.Errorf("a disabled check ran anyway: %v", err)
	}
}

// A driver handed a client it did not create should not issue commands the
// caller did not ask for, particularly administrative ones.
func TestProbeModeDefaultsByOwnership(t *testing.T) {
	if !driverutil.ProbeDefault.Resolve(true) {
		t.Error("a driver that opened its own connection should probe")
	}
	if driverutil.ProbeDefault.Resolve(false) {
		t.Error("a driver handed a client should not probe by default")
	}
	if !driverutil.ProbeOn.Resolve(false) || driverutil.ProbeOff.Resolve(true) {
		t.Error("the explicit modes are not being honoured")
	}
}

// A capability nobody verified is not one anybody should depend on.
func TestUnverifiedCapabilitiesAreUnknown(t *testing.T) {
	d := iqkvs.Descriptor{
		Capabilities: iqkvs.CapWatch | iqkvs.CapTTL,
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{
			iqkvs.CapWatch: iqkvs.Native,
			iqkvs.CapTTL:   iqkvs.Native,
		},
	}
	driverutil.MarkUnknown(&d, iqkvs.CapWatch)

	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Unknown {
		t.Errorf("SupportFor(watch) = %v", got)
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.Native {
		t.Errorf("an unrelated capability changed to %v", got)
	}
	if !d.Limits.ConfigDependent {
		t.Error("the limits were not marked as depending on unverified configuration")
	}
}

// A batch retried on the word of an item that was certainly not written would
// send again one that may have been.
func TestABatchErrorDoesNotHideAnAmbiguousItem(t *testing.T) {
	definite := driverutil.Wrap(iqkvs.OpSetMany, "test", errors.New("refused"),
		driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff})
	ambiguous := driverutil.Wrap(iqkvs.OpSetMany, "test", errors.New("reply lost"),
		driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryUnsafe, Ambiguous: true})

	for name, errs := range map[string][]error{
		"definite first":  {definite, nil, ambiguous},
		"ambiguous first": {ambiguous, nil, definite},
	} {
		err := driverutil.CollectBatchErrors(errs)
		if !iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err) {
			t.Errorf("%s: ambiguous %v, retryable %v; want an ambiguous error nobody retries",
				name, iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err))
		}
		var batch *iqkvs.BatchError
		if !errors.As(err, &batch) || !slices.Equal(batch.Indexes, []int{0, 2}) || !batch.Partial {
			t.Errorf("%s: %#v, want positions 0 and 2 of a partial batch", name, err)
		}
	}
}
