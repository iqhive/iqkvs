package redis

import (
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/redis/rueidis"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestTheServersOwnErrorSurvives checks the half of the driver report's eighth item a
// store surface can decide without a fault injector.
//
// A caller who needs to know exactly what the server said reaches for
// errors.As. A driver that turned every failure into a message of its own would
// leave them parsing text, so the portable error wraps the client library's
// rather than replacing it.
func TestTheServersOwnErrorSurvives(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	_, err := store.Increment(ctx, "counter", 1, 0)
	if err == nil {
		t.Fatal("incrementing a value that is not a number succeeded")
	}

	// The portable shape first: a caller branching on the sentinel gets the
	// same answer from every driver.
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("the error does not carry the portable sentinel: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the error is not an *OpError: %v", err)
	}
	if opErr.Operation != iqkvs.OpIncrement {
		t.Errorf("the error names the operation %v", opErr.Operation)
	}
	if opErr.Ambiguous {
		t.Error("a refusal the server sent is marked ambiguous; the server answered, so nothing is in doubt")
	}

	// Then the half this test is named for, and the half it used to leave out.
	// A caller who has to know exactly what the server said reaches for
	// errors.As, and a refusal that carried only the portable sentinel left
	// them with nothing to reach.
	native, ok := errutil.AsType[*rueidis.RedisError](err)
	if !ok {
		t.Fatalf("the server's own error did not survive the portable one: %v", err)
	}
	if !strings.Contains(err.Error(), native.Error()) {
		t.Errorf("the rendered error drops what the server said: %v", err)
	}

	// And the other refusal, which means something different and which a
	// caller acts on differently: a counter at the end of its range still
	// holds its old value.
	if err := store.Set(ctx, "big", []byte(strconv.FormatInt(math.MaxInt64, 10))); err != nil {
		t.Fatal(err)
	}
	_, overflow := store.Increment(ctx, "big", 1, 0)
	if !errors.Is(overflow, iqkvs.ErrOverflow) {
		t.Fatalf("incrementing past the end of the range returned %v", overflow)
	}
	if _, ok := errutil.AsType[*rueidis.RedisError](overflow); !ok {
		t.Errorf("the server's own error did not survive an overflow: %v", overflow)
	}

	// Neither refusal carries the value, which is the error-classification contract's rule and the one
	// that otherwise puts a caller's data in a log. The value here is a string
	// nothing else in either message could be.
	for _, refusal := range []error{err, overflow} {
		if strings.Contains(refusal.Error(), "not a number") {
			t.Errorf("the error carries the value: %v", refusal)
		}
	}
}

// TestANativeErrorReachesTheCaller checks the same rule on the path where the
// server's own error is what the caller wants.
func TestANativeErrorReachesTheCaller(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	// A key holding a Redis type this store does not manage is somebody else's
	// data in this store's key space, and the server says which type.
	h.server.Lpush("a-list", "item")
	_, _, err := store.Get(ctx, "a-list")
	if err == nil {
		t.Fatal("reading a key of another type succeeded")
	}
	if _, ok := errutil.AsType[*rueidis.RedisError](err); !ok {
		t.Errorf("the client library's own error did not survive: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCorrupt {
		t.Errorf("a key of another type arrived as %v", err)
	}
}

// TestClassifyDecidesAmbiguity is the rule the whole error model turns on,
// stated over the two shapes a wire fault comes in.
//
// A connection refused before the request left means the write certainly did
// not happen and may be retried freely. A connection lost after the request was
// sent means nobody knows, and retrying a write then duplicates its effect.
// Drivers that do not make this distinction retry everything and corrupt data
// occasionally, which is worse than retrying nothing.
//
// The faults themselves are driven through a proxy by the integration harness,
// which needs a server this checkpoint cannot start. What is decided here is
// the mapping from a transport failure and what this driver knows about it to
// the judgement a caller acts on.
func TestClassifyDecidesAmbiguity(t *testing.T) {
	lost := &net.OpError{Op: "read", Err: io.ErrUnexpectedEOF}

	for _, row := range []struct {
		name      string
		err       error
		isWrite   bool
		sent      bool
		ambiguous bool
		retry     iqkvs.RetryClass
	}{
		{
			name: "AWriteCutBeforeItWasSent", err: lost, isWrite: true, sent: false,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
		{
			name: "AWriteCutAfterItWasSent", err: lost, isWrite: true, sent: true,
			ambiguous: true, retry: iqkvs.RetryUnsafe,
		},
		{
			name: "AReadIsNeverAmbiguous", err: lost, isWrite: false, sent: true,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
		{
			name: "ACancelledCallIsNotRetried", err: context.Canceled, isWrite: true, sent: false,
			ambiguous: false, retry: iqkvs.RetryNever,
		},
		{
			name: "TheClientShuttingDownAppliedNothing", err: rueidis.ErrClosing, isWrite: true, sent: true,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := classify(row.err, row.isWrite, row.sent)
			if got.Ambiguous != row.ambiguous {
				t.Errorf("ambiguous is %v, want %v", got.Ambiguous, row.ambiguous)
			}
			if got.Retry != row.retry {
				t.Errorf("the retry class is %v, want %v", got.Retry, row.retry)
			}
		})
	}

	if got := classify(nil, true, true); got.Kind != iqkvs.KindUnknown || got.Ambiguous || got.Retry != iqkvs.RetryNever {
		t.Errorf("a nil error was classified as %+v", got)
	}
}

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

// TestNothingIsSentForARefusedCall counts the commands the server received.
//
// Three clauses of this checkpoint can be decided only by the server's own
// record of what arrived, because from the caller's side a refusal before the
// round trip and a refusal after it look the same. The record is what says the
// validation happened here: an over-long key, an over-large value and a call
// whose context was already cancelled each produce an error with nothing on the
// wire.
func TestNothingIsSentForARefusedCall(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	limits := store.Descriptor().Limits

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, row := range []struct {
		name     string
		call     func() error
		sentinel error
	}{
		{
			name:     "KeyBeyondThePublishedLimit",
			call:     func() error { return store.Set(t.Context(), strings.Repeat("k", limits.MaxKeyBytes+1), []byte("v")) },
			sentinel: iqkvs.ErrKeyTooLarge,
		},
		{
			name:     "EmptyKey",
			call:     func() error { return store.Set(t.Context(), "", []byte("v")) },
			sentinel: iqkvs.ErrInvalidKey,
		},
		{
			name:     "ValueBeyondThePublishedLimit",
			call:     func() error { return store.Set(t.Context(), "k", make([]byte, limits.MaxValueBytes+1)) },
			sentinel: iqkvs.ErrValueTooLarge,
		},
		{
			name:     "ExpiryOfZero",
			call:     func() error { return store.SetTTL(t.Context(), "k", []byte("v"), 0) },
			sentinel: iqkvs.ErrInvalidTTL,
		},
		{
			name:     "ContextAlreadyCancelled",
			call:     func() error { return store.Set(cancelled, "k", []byte("v")) },
			sentinel: context.Canceled,
		},
		{
			name: "BatchWithOneBadItem",
			call: func() error {
				return store.SetMany(t.Context(), []iqkvs.SetItem{
					{Key: "good", Value: []byte("v")},
					{Key: strings.Repeat("k", limits.MaxKeyBytes+1), Value: []byte("v")},
				})
			},
			sentinel: iqkvs.ErrKeyTooLarge,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := h.server.Server().TotalCommands()
			err := row.call()
			after := h.server.Server().TotalCommands()

			if !errors.Is(err, row.sentinel) {
				t.Fatalf("the call returned %v, want %v", err, row.sentinel)
			}
			if after != before {
				t.Errorf("the server received %d command(s) for a call that was refused here", after-before)
			}
		})
	}
}

// TestARefusedCommandIsIssuedOnce is the evidence that this driver adds no
// retry of its own.
//
// Nothing in this repository retries on the caller's behalf. The retry class in
// the error says whether a retry could help and the decision is the caller's,
// because a driver that retried a write nobody could tell had been applied
// would duplicate it. A counter over a value that is not a number is a refusal
// the server produces reliably, so it is what the count is taken over.
func TestARefusedCommandIsIssuedOnce(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}

	before := h.server.Server().TotalCommands()
	_, err := store.Increment(ctx, "counter", 1, 0)
	after := h.server.Server().TotalCommands()

	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Fatalf("incrementing a value that is not a number returned %v", err)
	}
	if issued := after - before; issued != 1 {
		t.Errorf("a refused increment cost %d commands; this driver issues one and reports the refusal", issued)
	}
	if iqkvs.IsRetryable(err) {
		t.Error("the refusal is marked retryable, so middleware above will send it again")
	}
	if value, _, _ := store.Get(ctx, "counter"); string(value) != "not a number" {
		t.Errorf("the value became %q after a refused increment", value)
	}
}

// TestOperationsCostTheRequestsTheMappingStates pins what the mapping document
// says each operation becomes, at the only place the claim is checkable without
// a container.
//
// Section 3 budgets a remote adapter in round trips, so the number of
// requests an operation costs is part of its mapping rather than a detail of
// it. These are the operations whose count is part of the claim: a read is one
// command, an existence check is one command rather than a read whose value is
// thrown away, and a batch of ten keys is one request rather than ten.
//
// Two of them cost more than one, and both are here because a cost that is not
// counted is a cost that grows. Persist sends its existence check with the
// command rather than after it, so the two travel together. Increment carrying
// an expiry against a key that already exists is the one operation in this
// driver that puts two requests on the wire one after the other: what the first
// answered is what decides whether the second is needed, so they cannot be
// pipelined, and the alternative arrangement gives a permanent key an expiry.
func TestOperationsCostTheRequestsTheMappingStates(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	for _, key := range keys {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	for _, row := range []struct {
		name string
		call func()
		want int
	}{
		{"Get", func() { _, _, _ = store.Get(ctx, "a") }, 1},
		{"Exists", func() { _, _ = store.Exists(ctx, "a") }, 1},
		{"Set", func() { _ = store.Set(ctx, "a", []byte("v")) }, 1},
		{"Delete", func() { _ = store.Delete(ctx, "zz") }, 1},
		{"Swap", func() { _, _, _ = store.Swap(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) }, 1},
		{"GetManyOfTen", func() { _, _ = store.GetMany(ctx, keys, nil) }, 1},
		{"SetManyOfTen", func() {
			items := make([]iqkvs.SetItem, len(keys))
			for i, key := range keys {
				items[i] = iqkvs.SetItem{Key: key, Value: []byte(key)}
			}
			_ = store.SetMany(ctx, items)
		}, 1},
		{"DeleteManyOfTen", func() { _ = store.DeleteMany(ctx, keys) }, 1},
		// Persist answers a question PERSIST alone cannot, so it sends the
		// existence check with it rather than after it.
		{"Persist", func() { _, _ = store.Persist(ctx, "a") }, 2},
		{"IncrementWithNoExpiry", func() { _, _ = store.Increment(ctx, "counter", 1, 0) }, 1},
		// The conditional write both creates the counter and gives it its
		// expiry, so a counter this call created costs one request.
		{"IncrementCreatingWithAnExpiry", func() { _, _ = store.Increment(ctx, "fresh-counter", 1, time.Minute) }, 1},
		// And a counter that was already there costs the conditional write that
		// did not apply, and then the increment.
		{"IncrementWithAnExpiryOnAnExistingKey", func() { _, _ = store.Increment(ctx, "fresh-counter", 1, time.Minute) }, 2},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := h.server.Server().TotalCommands()
			row.call()
			if issued := h.server.Server().TotalCommands() - before; issued != row.want {
				t.Errorf("%s cost %d commands, want %d", row.name, issued, row.want)
			}
		})
	}
}
