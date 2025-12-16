package redis

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
)

// TestAnUnimplementedInterfaceIsAbsent checks the explicit-capability rule from the side a
// caller sees.
//
// A driver that implemented a method and always failed it would satisfy a type
// assertion, so a caller checking for the capability would take the fast path
// and get an error at every call. What this driver does not do, it does not
// have, and a type assertion for it fails.
func TestAnUnimplementedInterfaceIsAbsent(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	var store iqkvs.Store = h.open(t)

	for _, row := range []struct {
		name    string
		present bool
	}{
		{"Transactor", isType[iqkvs.Transactor](store)},
		{"Watcher", isType[iqkvs.Watcher](store)},
		{"CompareAndSwapper", isType[iqkvs.CompareAndSwapper](store)},
		{"VersionedReader", isType[iqkvs.VersionedReader](store)},
		{"ValueCompareAndSwapper", isType[iqkvs.ValueCompareAndSwapper](store)},
		{"NumericVersion", isType[iqkvs.NumericVersion](store)},
		{"Clearer", isType[iqkvs.Clearer](store)},
		{"Imager", isType[iqkvs.Imager](store)},
		{"Flusher", isType[iqkvs.Flusher](store)},
		{"Viewer", isType[iqkvs.Viewer](store)},
		{"PrefixCounter", isType[iqkvs.PrefixCounter](store)},
	} {
		if row.present {
			t.Errorf("the store implements %s, which its descriptor does not claim and this checkpoint does not build",
				row.name)
		}
	}

	// The other half of the same rule: what it does claim, it has.
	for _, row := range []struct {
		name    string
		present bool
	}{
		{"AppendReader", isType[iqkvs.AppendReader](store)},
		{"Exister", isType[iqkvs.Exister](store)},
		{"Counter", isType[iqkvs.Counter](store)},
		{"AtomicBatcher", isType[iqkvs.AtomicBatcher](store)},
		{"Scanner", isType[iqkvs.Scanner](store)},
		{"IteratorScanner", isType[iqkvs.IteratorScanner](store)},
		{"PrefixDeleter", isType[iqkvs.PrefixDeleter](store)},
	} {
		if !row.present {
			t.Errorf("the store does not implement %s, which its descriptor claims", row.name)
		}
	}
}

// isType reports whether a store satisfies an interface.
func isType[T any](store iqkvs.Store) bool {
	_, ok := store.(T)
	return ok
}

// TestScanRefusesWhatItCannotDo checks that an enumeration this backend cannot
// perform is refused rather than approximated.
//
// Each of these is a capability the descriptor does not claim. Silently
// enumerating forwards when asked for a reverse enumeration, or ignoring a
// range bound, produces results that look right and are not, which is the one
// failure a caller cannot detect.
func TestScanRefusesWhatItCannotDo(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	for _, row := range []struct {
		name    string
		options iqkvs.ScanOptions
		names   string
	}{
		{"Reverse", iqkvs.ScanOptions{Limit: 10, Direction: iqkvs.Reverse}, "order"},
		{"RangeStart", iqkvs.ScanOptions{Limit: 10, Start: "a"}, "order"},
		{"RangeEnd", iqkvs.ScanOptions{Limit: 10, End: "z"}, "order"},
		{"Consistent", iqkvs.ScanOptions{Limit: 10, Consistent: true}, "snapshot"},
		{"Cursor", iqkvs.ScanOptions{Limit: 10, Cursor: "42"}, "resume"},
	} {
		t.Run(row.name, func(t *testing.T) {
			var got error
			for _, err := range store.Scan(ctx, row.options) {
				got = err
			}
			if !errors.Is(got, iqkvs.ErrUnsupported) {
				t.Fatalf("the scan returned %v, want an unsupported error", got)
			}
			if !strings.Contains(got.Error(), row.names) {
				t.Errorf("the refusal does not say why: %v", got)
			}
			if iqkvs.IsRetryable(got) {
				t.Error("the refusal is marked retryable, so a caller will ask again for ever")
			}

			// The iterator shape refuses the same options, and can do it
			// before the enumeration starts rather than as its first element.
			if _, err := store.NewIterator(ctx, row.options); !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("NewIterator returned %v, want an unsupported error", err)
			}
		})
	}
}

// TestCrossSlotAtomicBatchIsRefusedByName checks the rule that makes an
// indivisible batch mean anything in a cluster.
//
// A cluster commits a command within one hash slot and nothing wider. Splitting
// a batch that spans two into two batches that are each indivisible is not the
// same promise, so the batch is refused and the refusal says how to fix it.
//
// No cluster runs in this checkpoint, so the deployment is the flag the driver
// reads rather than a cluster. That decides this driver's rule and not the
// server's behaviour, which a run against the three-node cluster settles.
func TestCrossSlotAtomicBatchIsRefusedByName(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	store.cfg.Cluster = true
	ctx := t.Context()

	spanning := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}}
	err := store.AtomicSetMany(ctx, spanning)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("a cross-slot atomic batch returned %v, want an invalid-argument error", err)
	}
	if _, ok := errutil.AsType[*crossSlotError](err); !ok {
		t.Errorf("the refusal cannot be told from any other invalid argument: %v", err)
	}
	if !strings.Contains(err.Error(), "hash slot") {
		t.Errorf("the refusal does not name the rule: %v", err)
	}
	for _, item := range spanning {
		if _, found, _ := store.Get(ctx, item.Key); found {
			t.Errorf("%q was written by a batch that was refused", item.Key)
		}
	}

	if err := store.AtomicDeleteMany(ctx, []string{"a", "b"}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a cross-slot atomic delete returned %v, want an invalid-argument error", err)
	}

	// A common hash tag is the fix, and it works.
	tagged := []iqkvs.SetItem{{Key: "{one}a", Value: []byte("1")}, {Key: "{one}b", Value: []byte("2")}}
	if err := store.AtomicSetMany(ctx, tagged); err != nil {
		t.Fatalf("a same-slot atomic batch was refused: %v", err)
	}
	for _, item := range tagged {
		if _, found, _ := store.Get(ctx, item.Key); !found {
			t.Errorf("%q was not written by a batch that was accepted", item.Key)
		}
	}

	// The ordinary batch has no such rule, because it promises nothing about
	// indivisibility.
	if err := store.SetMany(ctx, spanning); err != nil {
		t.Errorf("the ordinary batch refused a cross-slot write: %v", err)
	}
}

// TestAtomicBatchWithExpiriesIsOneTransaction checks the path that has no
// single command.
//
// MSET carries no expiry, so a batch that has one is written between MULTI and
// EXEC. What matters is that it is still all or nothing and that the expiries
// arrive.
func TestAtomicBatchWithExpiriesIsOneTransaction(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	items := []iqkvs.SetItem{
		{Key: "{t}a", Value: []byte("1"), TTL: time.Minute},
		{Key: "{t}b", Value: []byte("2"), TTL: time.Minute},
	}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("an atomic batch with expiries: %v", err)
	}
	for _, item := range items {
		info, err := store.Expiration(ctx, item.Key)
		if err != nil {
			t.Fatalf("reading the expiry of %q: %v", item.Key, err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Errorf("%q is %v, want an expiry", item.Key, info.State)
		}
	}
}

// TestAtomicBatchMixesExpiries is the batch the portable model allows and this
// driver used to refuse.
//
// An expiry is a property of an item and not of a batch: iqkvs.SetItem carries
// one each and zero means the item is persistent. So a batch may carry one on
// some items and not on others, the reference model accepts it, SetMany accepts
// it, and the indivisible form has to as well. It used to send PX 0 for every
// item whose expiry was zero, which the server refuses, so a mixed batch wrote
// nothing and returned an error naming an expiry the caller never asked for.
func TestAtomicBatchMixesExpiries(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	items := []iqkvs.SetItem{
		{Key: "{m}expiring", Value: []byte("1"), TTL: time.Minute},
		{Key: "{m}permanent", Value: []byte("2")},
	}
	sent := h.record(t)
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("an atomic batch mixing an expiry with none: %v", err)
	}

	// What arrived, rather than what can be read back: an item written with an
	// expiry of nothing and one written with no expiry leave the same value
	// under the same key, and only the server's record tells them apart. The
	// transaction runs on a connection nobody else is using, which the client
	// library opens when it is first asked for and hands a handshake, so the
	// transaction is the tail of the record rather than the whole of it.
	arrived := sent.take()
	wanted := [][]string{
		{"MULTI"},
		{"SET", "{m}expiring", "1", "PX", "60000"},
		{"SET", "{m}permanent", "2"},
		{"EXEC"},
	}
	start := slices.IndexFunc(arrived, func(cmd []string) bool { return cmd[0] == "MULTI" })
	if start < 0 || start+len(wanted) > len(arrived) {
		t.Fatalf("the server received %v, want a transaction in it", arrived)
	}
	for i, want := range wanted {
		if got := arrived[start+i]; !slices.Equal(got, want) {
			t.Errorf("the server received %v, want %v", got, want)
		}
	}

	for _, item := range items {
		value, found, err := store.Get(ctx, item.Key)
		if err != nil {
			t.Fatalf("reading %q back: %v", item.Key, err)
		}
		if !found || string(value) != string(item.Value) {
			t.Errorf("%q is %q, %v, want %q", item.Key, value, found, item.Value)
		}
	}

	// The expiry landed on the item that asked for one and on no other. An
	// item with no expiry is persistent, which is what zero means, rather than
	// an item whose expiry is zero.
	states := map[string]iqkvs.ExpirationState{
		"{m}expiring":  iqkvs.ExpirationScheduled,
		"{m}permanent": iqkvs.ExpirationPersistent,
	}
	for key, want := range states {
		info, err := store.Expiration(ctx, key)
		if err != nil {
			t.Fatalf("reading the expiry of %q: %v", key, err)
		}
		if info.State != want {
			t.Errorf("%q is %v, want %v", key, info.State, want)
		}
	}
}

// TestFlushDBIsRefusedUnlessConfigured checks the one command that empties a
// database somebody else may be sharing.
//
// It is the only way this driver removes a key nobody named, which is why there
// is no Clear and why DeletePrefix refuses the empty prefix: each of those
// would reach the same outcome without passing the gate. It is off unless the
// configuration turns it on in a line a reviewer can see.
func TestFlushDBIsRefusedUnlessConfigured(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()

	store := h.open(t)
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	err := store.FlushDB(ctx)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("FlushDB without AllowFlush returned %v, want an invalid-argument error", err)
	}
	if !strings.Contains(err.Error(), "AllowFlush") {
		t.Errorf("the refusal does not name the field that permits it: %v", err)
	}
	if _, found, _ := store.Get(ctx, "k"); !found {
		t.Error("a refused FlushDB emptied the database anyway")
	}

	permitted := h.open(t, WithAllowFlush())
	if err := permitted.FlushDB(ctx); err != nil {
		t.Fatalf("FlushDB with AllowFlush returned %v", err)
	}
	if _, found, _ := permitted.Get(ctx, "k"); found {
		t.Error("FlushDB left the database populated")
	}
}

// TestACommandTheServerDoesNotHaveIsUnsupported checks the claim the package
// documentation makes about a server older than the version window.
//
// It is the one place the kind is decided by this driver rather than by the
// classifier, so it is the one place a claim in the documentation could quietly
// stop being true. The refusal is stated as a text the server sends, because a
// server old enough to send it is one this checkpoint cannot start; what is
// decided here is the mapping from that answer to an unsupported operation, and
// what a real Redis 6 answers is a question for a run against one.
func TestACommandTheServerDoesNotHaveIsUnsupported(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	fromServer := errors.New("ERR unknown command 'GETEX', with args beginning with: ")
	err := store.wrap(iqkvs.OpGetAndTouch, fromServer, true, true)

	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a command the server does not have arrived as %v, want an unsupported operation", err)
	}
	if !errors.Is(err, fromServer) {
		t.Error("the server's own error did not survive, so errors.As cannot reach the client library's type")
	}
	if iqkvs.IsRetryable(err) {
		t.Error("an unsupported operation is marked retryable, so a caller will ask a server that cannot answer again")
	}

	// Every other server error stays what it was: this is a narrow rule about
	// a command that is not there, not a way of turning refusals into
	// unsupported operations.
	other := errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	if err := store.wrap(iqkvs.OpGet, other, false, true); errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("an ordinary server refusal was reported as unsupported: %v", err)
	}
	if store.wrap(iqkvs.OpGet, nil, false, true) != nil {
		t.Error("a nil error became an error")
	}
}
