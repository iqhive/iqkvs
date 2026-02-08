package etcd

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// TestConformance runs the portable contract against this driver.
//
// It runs against an in-process etcd rather than a container, which decides
// everything about this driver that is not the cluster's own behaviour: the
// mapping, the validation, the error classification, the enumeration, the
// transaction and the descriptor's agreement with the method set. What it
// cannot decide is a leader change, a lagging member and a compaction under
// load, which are this checkpoint's cluster tests and the integration run's.
//
// There is no injected clock. A store cannot inject a cluster's clock, so every
// expiry case falls back to real time, and the suite asks its expiry questions
// with a minute-long expiry against a contract that waits five seconds, so
// every one of them skips in every run this file makes. That is nine cases per
// run, and it is worth saying plainly rather than reading off a skip count:
// CapTTL, Toucher, Persister and GetToucher behaviour is not decided by the
// suite here at all.
//
// Two things decide it instead. TestExpiry beside this asks the same questions
// at expiries a test can afford to wait for, and
// TestConformanceWithRealExpiries runs the suite itself with the contract's
// bound raised, which costs minutes and is therefore opt-in rather than
// skipped.
func TestConformance(t *testing.T) {
	h := newHarness()
	kvtest.Conformance(t, h.factory(), kvtest.WithScanCursor(scanCursor))
}

// scanCursor hands the suite the resumption token the portable options take and
// no portable call produces.
//
// The token comes from [Store.Enumerate], which is this driver's own surface
// for exactly this gap, so what the suite resumes is a cursor a caller of this
// driver can obtain. A store the suite has wrapped is not this driver's, and
// the enumeration of the wrapper is not the enumeration of what it wraps, so
// the hook refuses rather than handing back a token for the wrong keyspace.
func scanCursor(tb testing.TB, st iqkvs.Store, opts iqkvs.ScanOptions) ([]string, string, error) {
	store, ok := st.(*Store)
	if !ok {
		return nil, "", fmt.Errorf("the suite is running against %T rather than this driver's own store, whose cursor is the one that resumes", st)
	}
	enumeration := store.Enumerate(tb.Context(), opts)
	var keys []string
	for entry, err := range enumeration.Entries() {
		if err != nil {
			return nil, "", err
		}
		keys = append(keys, entry.Key)
	}
	return keys, enumeration.Cursor(), nil
}

// discardHistory compacts the cluster past every change made before it was
// called, which is what makes a resumption from an earlier revision
// unanswerable.
//
// Past rather than up to. etcd discards the revisions before the one it is
// given and keeps that one, so compacting at the present would leave the change
// a resuming subscriber asks for exactly where it was, the resumption would be
// answered normally and the case would decide nothing. A key of its own,
// outside every store's scope, is written first so that there is a later
// revision to compact at.
//
// Compaction is a property of the whole cluster rather than of a keyspace, so a
// run that uses this must be against a node of its own: compacting the shared
// node would discard the revisions every other test in the package is
// enumerating and watching from.
func discardHistory(tb testing.TB, st iqkvs.Store) error {
	store, ok := st.(*Store)
	if !ok {
		return fmt.Errorf("the suite is running against %T rather than this driver's own store, which is what can reach the cluster", st)
	}
	ctx := tb.Context()
	marker := fmt.Sprintf("/iqkvs-test/compaction/%d", prefixCounter.Add(1))
	written, err := store.Client().Put(ctx, marker, "a revision to compact at")
	if err != nil {
		return err
	}
	_, err = store.Client().Compact(ctx, written.Header.Revision)
	return err
}

// TestConformanceAtARevision runs the suite over a node of its own with both of
// the hooks the revisioned cases need.
//
// It is a run of its own rather than an option on the run above because one of
// the two hooks compacts, which is a change to the whole cluster's history and
// not to a keyspace. The two cases it decides are the ones a store with a
// revision can be held to and no store in this tree could be held to before:
// that a resumption of an enumeration neither duplicates nor misses, and that a
// resumption of a subscription into history the cluster has discarded says so
// rather than quietly starting from the present.
func TestConformanceAtARevision(t *testing.T) {
	h := newOwnHarness(t)
	kvtest.Conformance(t, h.factory(),
		kvtest.WithScanCursor(scanCursor),
		kvtest.WithDiscardHistory(discardHistory))
}

// realExpiriesVar turns on the conformance run that waits for real expiries.
const realExpiriesVar = "IQKVS_ETCD_REAL_EXPIRIES"

// realExpiryWait is how long that run will wait for one expiry.
//
// The suite's expiries are a minute and it waits one of them plus two
// resolutions, so seventy seconds is the smallest bound that lets the cases run
// at all. It is deliberately not larger: the one case it still excludes asks
// for an hour-long expiry and waits half of it, and a bound that admitted that
// would turn a run of minutes into a run of half an hour.
//
// It is calibrated for the default store and for that store alone. A pooled
// strategy publishes a resolution that carries its bucket as well as the margin
// and the lease's second, so the contract waits two of those per expiry: at the
// bucket width the strategy table uses that is over four minutes a case, and at
// a wider one it is longer still. This run is over the default store, a pooled
// store's expiry cases are not run with real expiries anywhere, and
// TestExpiryResolutionBoundsTheOverrun and TestExpiryIsNeverShortenedEndToEnd
// are what decide a pooled store's expiries instead. A reader who raises this
// bound for a pooled run has to raise it by the bucket rather than by a little.
const realExpiryWait = 70 * time.Second

// TestConformanceWithRealExpiries runs the suite with the contract's bound on
// waiting raised, so that the expiry cases run rather than skip.
//
// It is the answer to what TestConformance cannot decide, and it is opt-in
// because of what it costs: every case that reaches an expiry waits a real
// minute-long expiry out, and there are eight of them. The run logs its own
// wall time, so the next person to add a case knows what they are adding to. It
// is behind an environment variable rather than behind a skip somebody might
// not notice.
//
// One case still skips, and it is the one whose name a reader would most want:
// ExpiryNeverArrivesEarly asks for an hour-long expiry and waits half of it, so
// admitting it would cost half an hour. The property it checks is the one
// TestExpiry/ExpiryNeverArrivesEarly checks at three seconds, and
// TestExpiryIsNeverShortenedEndToEnd checks against every strategy.
func TestConformanceWithRealExpiries(t *testing.T) {
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases, which wait for real minute-long expiries", realExpiriesVar)
	}

	h := newHarness()
	// The contract is the one the suite would have derived, with the single
	// field changed that decides whether a case waits or skips. Deriving it
	// rather than writing one out is what keeps this run held to the same
	// descriptor as every other.
	contract := kvtest.ContractOf(iqkvs.Inspect(h.open(t)))
	contract.MaxTTLWait = realExpiryWait

	started := time.Now()
	kvtest.Conformance(t, h.factory(), kvtest.WithContract(contract))
	t.Logf("the suite with real expiries took %v", time.Since(started).Round(time.Second))
}

// TestConformanceSerializable runs the suite again over a store whose reads are
// serialisable, because that is a different descriptor rather than the same one
// with a flag: it publishes eventual consistency, and the suite asks a store
// what it claims before it asks what it does.
func TestConformanceSerializable(t *testing.T) {
	h := newHarness()
	kvtest.Conformance(t, h.factory(WithSerializableReads()))
}

// TestConformanceConcurrentBatch runs the suite over the other of criterion 42's two
// forms, so that the form which is not the default is held to the same
// contract as the one that is.
func TestConformanceConcurrentBatch(t *testing.T) {
	h := newHarness()
	kvtest.Conformance(t, h.factory(WithBatchReads(BatchReadConcurrent)))
}

// TestNestedConformance runs the suite under the wrappers.
//
// They are driver/file's four, less the one that needs a controllable clock:
// a prefixed store, an emulating store, the two composed, and the
// fault-injecting wrapper injecting nothing, which is the only configuration
// conformance can pass through.
func TestNestedConformance(t *testing.T) {
	h := newHarness()

	t.Run("Prefix", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(h.factory()(tb), "nested")
		})
	})

	t.Run("Emulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(h.factory()(tb))
		})
	})

	t.Run("PrefixAndEmulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(namespace.Prefix(h.factory()(tb), "nested"))
		})
	})

	t.Run("Faulty", func(t *testing.T) {
		// No faults are injected here: the question is whether the store keeps
		// the contract through a wrapper that could fail it.
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFaulty(h.factory()(tb), kvtest.FaultConfig{Seed: 1})
		})
	})
}

// TestConformanceUnderTimeout runs the suite through the portable timeout
// wrapper, which is the nesting that turns every call into one with a deadline.
func TestConformanceUnderTimeout(t *testing.T) {
	h := newHarness()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return iqkvs.WithTimeout(h.factory()(tb), timeoutPerOperation)
	})
}

// timeoutPerOperation is generous, because the wrapper is what is being tested
// rather than the cluster's latency, and a bound tight enough to fire on a busy
// machine would report the machine rather than the store.
const timeoutPerOperation = 20 * time.Second

// TestNamespacePrefixPerformsATransactionInsideTheNamespace decides that the
// wrapper this driver's nestings run under keeps the one capability it used to
// advertise and not implement.
//
// This driver is the first store in the tree to implement a Transactor, so it
// is the first that could see the disagreement: namespace.Prefix built its
// descriptor from the store it wrapped, kept the transaction capability and had
// no Txn method, and both nestings above skipped because of it. The wrapper now
// forwards the transaction and scopes the keys inside it, which a prefixed
// store can do where it cannot count or image one, because a transaction is
// expressed entirely in keys.
//
// The assertion is in three parts, because agreeing with itself is not the same
// as doing the work: the descriptor and the method set agree, a transaction
// runs, and what it wrote is inside the namespace rather than beside it.
func TestNamespacePrefixPerformsATransactionInsideTheNamespace(t *testing.T) {
	t.Parallel()
	inner := newHarness().open(t)
	wrapped := namespace.Prefix(inner, "nested")

	if !iqkvs.Inspect(wrapped).Capabilities.Has(iqkvs.CapTxn) {
		t.Fatal("a prefixed store over a transactional one advertises no transaction")
	}
	txn, offered := iqkvs.FeaturesOf(wrapped).Transactor()
	if !offered {
		t.Fatal("a prefixed store over a transactional one offers no Transactor")
	}
	if err := iqkvs.CheckDescriptorConsistency(wrapped); err != nil {
		t.Fatalf("the prefixed store disagrees with itself: %v", err)
	}

	ctx := t.Context()
	if err := txn.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("inside", []byte("written"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		value, found, err := tx.Get("inside")
		if err != nil {
			return err
		}
		if !found || string(value) != "written" {
			t.Errorf("a transaction did not read its own write: %q, found=%v", value, found)
		}
		return nil
	}); err != nil {
		t.Fatalf("running a transaction through a prefixed store: %v", err)
	}

	// The namespace is the point of the wrapper, so the key the transaction
	// wrote has to be the prefixed one. Reading it through the store
	// underneath at the unprefixed name is what tells the two apart.
	switch _, found, err := inner.Get(ctx, "inside"); {
	case err != nil:
		t.Fatalf("reading the unprefixed key: %v", err)
	default:
		if found {
			t.Error("a transaction through a prefixed store wrote outside the namespace")
		}
	}
	switch value, found, err := inner.Get(ctx, wrapped.PrefixString()+"inside"); {
	case err != nil:
		t.Fatalf("reading the prefixed key: %v", err)
	default:
		if !found || string(value) != "written" {
			t.Errorf("the transaction's write is not in the namespace: %q, found=%v", value, found)
		}
	}
}
