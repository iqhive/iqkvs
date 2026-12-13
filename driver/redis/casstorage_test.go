package redis

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// TestTheEnvelopeIsWhatIsStored decides what candidate (a) changes about the
// keyspace.
//
// It is the claim the plan makes about this candidate and the one a caller has
// to believe before choosing it: a value written this way is not one a plain
// GET reads. Reading it back through the client rather than through the store
// is the only way to see that, because the store decodes it again on the way
// out.
func TestTheEnvelopeIsWhatIsStored(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	client := store.Client()

	if err := store.Set(ctx, "enveloped", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	stored, err := client.Do(ctx, client.B().Get().Key("enveloped").Build()).ToString()
	if err != nil {
		t.Fatal(err)
	}
	payload, first := decodeEnvelope([]byte(stored))
	if first < 1 || string(payload) != "payload" {
		t.Fatalf("the stored value is %q, and the format both Redis drivers must write is iq1|<ver>|payload", stored)
	}

	if err := store.Set(ctx, "enveloped", []byte("second")); err != nil {
		t.Fatal(err)
	}
	stored, err = client.Do(ctx, client.B().Get().Key("enveloped").Build()).ToString()
	if err != nil {
		t.Fatal(err)
	}
	if stored != string(rediswire.EncodeEnvelope(first+1, []byte("second"))) {
		t.Errorf("the second write stored %q, so the version does not move with the value", stored)
	}

	value, found, err := store.Get(ctx, "enveloped")
	if err != nil || !found || string(value) != "second" {
		t.Errorf("the store read back %q found=%v err=%v, so a caller sees the envelope", value, found, err)
	}
}

// TestAValueAnotherClientWroteHasNoVersion decides what the envelope does about
// a keyspace it shares.
//
// The server is shared, and something else writing a plain value into a key
// this store reads is a thing that happens rather than a fault. What must not
// happen is a compare-and-swap matching it: this driver cannot say what state a
// value it did not write is in, so no expectation matches it and the swap
// refuses.
func TestAValueAnotherClientWroteHasNoVersion(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	client := store.Client()

	if err := client.Do(ctx, client.B().Set().Key("foreign").Value("written elsewhere").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	value, found, err := store.Get(ctx, "foreign")
	if err != nil || !found || string(value) != "written elsewhere" {
		t.Fatalf("a foreign value read back as %q found=%v err=%v", value, found, err)
	}

	reader := store.(iqkvs.VersionedReader)
	read, found, err := reader.GetVersioned(ctx, "foreign")
	if err != nil || !found {
		t.Fatalf("a foreign value has no versioned read: found=%v err=%v", found, err)
	}
	swapper := store.(iqkvs.CompareAndSwapper)
	swapped, _, err := swapper.CompareAndSwap(ctx, "foreign", read.Version, []byte("mine"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatalf("swapping against a foreign value failed rather than refusing: %v", err)
	}
	if swapped {
		t.Error("a compare-and-swap matched a value this driver did not write")
	}
}

// TestTheEnvelopeNarrowsThePublishedValueLimit holds the descriptor to what the
// server will accept.
//
// A value that fits the server exactly does not fit it inside an envelope, so a
// store that published the server's own limit would accept a value and then be
// refused by the server after sending the whole of it.
func TestTheEnvelopeNarrowsThePublishedValueLimit(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	plain := casSubject{mode: CASEnvelope}.openCAS(t, h)
	enveloped := casSubject{mode: CASEnvelope, versioning: true}.openCAS(t, h)

	want := plain.Descriptor().Limits.MaxValueBytes - envelopeOverheadBound
	if got := enveloped.Descriptor().Limits.MaxValueBytes; got != want {
		t.Errorf("the enveloped store publishes %d bytes and the server accepts %d less the envelope, which is %d",
			got, plain.Descriptor().Limits.MaxValueBytes, want)
	}
}

// TestTheSidecarKeepsItsVersionBesideTheValue decides what candidate (b)
// changes about the keyspace.
//
// The value is exactly what the caller gave, which is the candidate's whole
// case, and the cost is the second key. Both halves are asserted here, because
// a reader choosing between (a) and (b) is choosing between these two
// paragraphs.
func TestTheSidecarKeepsItsVersionBesideTheValue(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	client := store.Client()

	if err := store.Set(ctx, "plainly", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	stored, err := client.Do(ctx, client.B().Get().Key("plainly").Build()).ToString()
	if err != nil {
		t.Fatal(err)
	}
	if stored != "payload" {
		t.Errorf("the stored value is %q, and this candidate stores what the caller gave", stored)
	}
	version, err := client.Do(ctx, client.B().Get().Key(companionKey("plainly")).Build()).ToString()
	if err != nil {
		t.Fatalf("reading the version key: %v", err)
	}
	if n, err := strconv.ParseInt(version, 10, 64); err != nil || n < 1 {
		t.Errorf("the version key holds %q after one write, which is not a version", version)
	}
	if slotOf("plainly") != slotOf(companionKey("plainly")) {
		t.Error("the version key is in another hash slot, so a cluster would send the program to a node that owns one of them")
	}
}

// TestTheSidecarRemovesBothKeys is the other half of keeping two.
//
// A version key left behind would answer for a key that is not there, and the
// next write would start from a version a caller may still be holding. Every
// removal this store performs takes the pair.
func TestTheSidecarRemovesBothKeys(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	client := store.Client()
	present := func(key string) bool {
		n, err := client.Do(ctx, client.B().Exists().Key(key).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return n > 0
	}

	for _, removal := range []struct {
		name string
		key  string
		call func(key string) error
	}{
		{"Delete", "one", func(key string) error { return store.Delete(ctx, key) }},
		{"DeleteMany", "two", func(key string) error {
			return store.(iqkvs.BatchWriter).DeleteMany(ctx, []string{key})
		}},
		{"AtomicDeleteMany", "three", func(key string) error {
			return store.(iqkvs.AtomicBatcher).AtomicDeleteMany(ctx, []string{key})
		}},
		{"DeletePrefix", "four", func(key string) error {
			return store.(iqkvs.PrefixDeleter).DeletePrefix(ctx, key)
		}},
	} {
		t.Run(removal.name, func(t *testing.T) {
			if err := store.Set(ctx, removal.key, []byte("v")); err != nil {
				t.Fatal(err)
			}
			if err := removal.call(removal.key); err != nil {
				t.Fatal(err)
			}
			if present(removal.key) {
				t.Error("the value is still there")
			}
			if present(companionKey(removal.key)) {
				t.Error("the version key outlived the value it describes")
			}
		})
	}
}

// TestTheSidecarHidesItsOwnKeys holds the enumeration to yielding the caller's
// keys and not this driver's bookkeeping.
//
// A version key yielded as an entry would be read, copied and deleted by
// anything walking the store, and a caller counting their keys would count
// this driver's as well as their own.
func TestTheSidecarHidesItsOwnKeys(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	for _, key := range []string{"alpha", "beta"} {
		if err := store.Set(ctx, key, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	var keys []string
	for key, err := range store.(iqkvs.Scanner).Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"alpha", "beta"}) {
		t.Errorf("the enumeration yielded %v, want the two keys the caller wrote", keys)
	}
}

// TestTheSidecarDoesNotClaimACount is the capability the second key takes away.
//
// DBSIZE counts every key in the database, and this candidate writes one of its
// own beside each of the caller's, so a count here would be wrong rather than
// approximate. The interface is absent rather than present and always failing,
// which is the explicit-capability rule and is what a caller's type assertion is for.
func TestTheSidecarDoesNotClaimACount(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	if _, ok := store.(iqkvs.Sizer); ok {
		t.Error("a store whose keyspace it doubles implements the count")
	}
	if store.Descriptor().Capabilities.Has(iqkvs.CapLen) {
		t.Error("the descriptor advertises a count the store cannot answer")
	}

	unversioned := casSubject{mode: CASSidecar}.openCAS(t, h)
	if _, ok := unversioned.(iqkvs.Sizer); !ok {
		t.Error("a store that keeps no version has lost the count, which nothing about it prevents")
	}
}

// TestTheSidecarNarrowsThePublishedKeyLimit holds the key limit to what a pair
// of keys costs.
//
// A key the server accepts whose version key it would refuse is a key this
// candidate cannot keep a version for, and the caller is owed that refusal here
// rather than from the server halfway through a write.
func TestTheSidecarNarrowsThePublishedKeyLimit(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	plain := casSubject{mode: CASSidecar}.openCAS(t, h)
	sidecar := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)

	limit := sidecar.Descriptor().Limits.MaxKeyBytes
	if limit >= plain.Descriptor().Limits.MaxKeyBytes {
		t.Fatalf("the versioned store publishes the same key limit, %d, as one that keeps no second key", limit)
	}
	if got := len(companionKey(strings.Repeat("k", limit))); got > plain.Descriptor().Limits.MaxKeyBytes {
		t.Errorf("a key at the published limit has a version key of %d bytes, which the server's own limit of %d refuses",
			got, plain.Descriptor().Limits.MaxKeyBytes)
	}
}

// TestTheTwoExpiriesTravelTogether holds the sidecar to the rule that makes it
// workable.
//
// A version key that outlived its value would describe a key that is not there,
// and one that died first would leave a value whose version no caller can
// match. Every operation that sets an
// expiry sets both.
func TestTheTwoExpiriesTravelTogether(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	client := store.Client()
	remaining := func(key string) int64 {
		millis, err := client.Do(ctx, client.B().Pttl().Key(key).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return millis
	}

	if err := store.(iqkvs.TTLWriter).SetTTL(ctx, "expiring", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if value, version := remaining("expiring"), remaining(companionKey("expiring")); version <= 0 || value <= 0 {
		t.Errorf("after a write with an expiry the value has %d ms and its version %d ms", value, version)
	}

	if _, err := store.(iqkvs.Toucher).Touch(ctx, "expiring", 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	value, version := remaining("expiring"), remaining(companionKey("expiring"))
	if version <= 0 || value <= 0 {
		t.Errorf("after a touch the value has %d ms and its version %d ms", value, version)
	}

	if _, err := store.(iqkvs.Persister).Persist(ctx, "expiring"); err != nil {
		t.Fatal(err)
	}
	if value, version := remaining("expiring"), remaining(companionKey("expiring")); value != -1 || version != -1 {
		t.Errorf("after persisting, the value reports %d and its version %d, and minus one is what a key with no expiry reports", value, version)
	}
}

// TestASwapReturnsAValueThatLooksLikeAnEnvelopeUnchanged is the defect an
// envelope invites.
//
// The previous value comes back from a program that has already taken the
// envelope off, so anything that unwrapped it again would eat a second one, and
// the value that looks like an envelope is exactly the value the other Redis
// driver writes. A caller storing one gets it back byte for byte.
func TestASwapReturnsAValueThatLooksLikeAnEnvelopeUnchanged(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			store := subject.openCAS(t, h)
			ctx := t.Context()

			looksLikeOne := []byte("iq1|7|a payload of its own")
			if err := store.Set(ctx, "shaped", looksLikeOne); err != nil {
				t.Fatal(err)
			}
			read, found, err := store.Get(ctx, "shaped")
			if err != nil || !found || string(read) != string(looksLikeOne) {
				t.Fatalf("a read gave %q found=%v err=%v", read, found, err)
			}

			swapper, ok := store.(iqkvs.Swapper)
			if !ok {
				t.Fatal("a compare-and-swap store has no Swap")
			}
			previous, had, err := swapper.Swap(ctx, "shaped", []byte("next"), iqkvs.WriteOptions{})
			if err != nil || !had {
				t.Fatalf("the swap gave had=%v err=%v", had, err)
			}
			if string(previous) != string(looksLikeOne) {
				t.Errorf("the swap returned %q and the caller stored %q", previous, looksLikeOne)
			}
		})
	}
}
