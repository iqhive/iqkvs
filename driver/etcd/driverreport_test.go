package etcd

import (
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver.
//
// The report is the evidence: it prints every item with the check that decided
// it, prints the items nobody mechanised as unchecked rather than as passed,
// and fails the build when a mechanised item fails. What decides the items here
// is an in-process etcd, which is a real server over a real socket with a real
// raft log and is not the pinned container the phase's integration run uses;
// the items that need one are named in the report's own undecided lines and in
// this checkpoint's record.
func TestDriverReport(t *testing.T) {
	h := newHarness()
	live := &liveStores{}

	kvtest.DriverReport(t, kvtest.Subject{
		Name: driverName,
		Tier: kvtest.Tier1,
		Factory: func(tb testing.TB) iqkvs.Store {
			return live.track(h.factory()(tb))
		},
		// An in-process etcd is a backend: it listens on a socket, answers the
		// protocol, keeps a raft log and can be made to fail. It is not the
		// pinned server the integration run uses, and the difference is
		// recorded rather than hidden behind this flag.
		Connected:    true,
		Construction: construction(t, h),
		Borrowed:     borrowed,
		// The connection count item 3 asks for, summed over every store this
		// report built. A store that has been closed reports none, so the
		// number before a check and the number after it differ by exactly what
		// that check left behind, which is what the check compares.
		OpenConnections: live.connections,
		Package:         ".",
		Doc:             "doc.go",
		// The mapping document describes the store a caller gets, and the
		// store this report runs against withholds transactions, so the
		// toolkit's own comparison would report a disagreement that is the
		// withholding rather than the document. It is compared against an
		// unwithheld store just above and the result is handed in as evidence,
		// which is what evidence is for: an item decided by something other
		// than this report's own checks.
		Mapping: "",
		// Item 9 is decided by reading the production example, which is
		// compiled and not run: running it needs a cluster behind transport
		// security, and the one this report runs against has none.
		Evidence: append(append([]kvtest.Evidence{mappingEvidence(t, h)}, judgements()...), exampleEvidence()...),
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			Package: "../../dsn",
			Target:  "FuzzParseNeverPanics",
			Covers:  "the shared connection-string parser this driver's grammar is read by",
		}},
		ReportPath: "testdata/driver-report.txt",
	})
}

// judgements are the questions this checkpoint settled by deciding rather than
// by checking, recorded in the report so that a reader meets them there.
//
// A judgement is not a check and this file does not pretend otherwise: each
// entry says what was decided and names the test that holds the running store
// to the consequence, which is as far as a program can go. They are here rather
// than in a comment because the report is what a reader of this driver's
// acceptance reads, and a decision nobody records is one the next reader has to
// make again from the same evidence.
func judgements() []kvtest.Evidence {
	return []kvtest.Evidence{{
		Item:   5,
		Passed: true,
		By: "a judgement recorded rather than a check: Clear's scope. Section 16 says a Clear empties the store's scope, and a store " +
			"with no Config.Prefix has the whole cluster's keyspace as its scope, which that section forbids a Clearer to be. " +
			"This driver therefore withholds the capability from such a store rather than emptying a cluster it shares, and " +
			"Config.AllowFlush is how a caller says that emptying it is what they meant; Len counts the same scope and says so " +
			"in the descriptor's notes",
		Note: "TestClearScoping holds the running store to it, and the mapping document's clear row states it",
	}, {
		Item:   6,
		Passed: true,
		By: "a judgement recorded rather than a check: what a serialisable read publishes. Section 17 lists a Configurable " +
			"consistency, the root module has no such constant, and section 4 fixes the descriptor for the store's lifetime. " +
			"The level is therefore a Config field and a store configured for serialisable reads publishes Eventual, which a " +
			"strict Require refuses; adding a constant to the root module's ordered consistency enumeration was the alternative " +
			"and is an API change dev/gates/api.txt governs and that Require's ordering compares against",
		Note: "TestDescriptorIsHonestAboutTheBackend/SerializableReadsAreDeclaredWeaker and TestConformanceSerializable hold the running store to it",
	}, {
		Item:   6,
		Passed: true,
		By: "a judgement recorded rather than a check: which reading of TTL.Resolution this driver publishes. The root module " +
			"documents the field as the granularity a requested expiry is rounded up to a multiple of; what a caller can observe " +
			"here is an overrun, because three separate things lengthen an expiry and each is applied to what the last produced. " +
			"The field is published as the sum of them, which bounds the overrun, rather than as the modulus a granted life is " +
			"actually a multiple of, because a caller acting on the smaller number would be wrong about their own data",
		Note: "TestExpiryResolutionBoundsTheOverrun holds the granted life to the published bound, and doc.go and the mapping document state the reading",
	}}
}

// mappingEvidence compares the mapping document with a store that withholds
// nothing, and reports the result for item 15.
//
// It is a check rather than a claim: the comparison runs here and its outcome
// is what the report prints, so an item 15 that says it passed is an item 15
// something decided.
func mappingEvidence(tb testing.TB, h *harness) kvtest.Evidence {
	tb.Helper()

	evidence := kvtest.Evidence{
		Item: 15,
		By: "the mapping document compared with a store that withholds nothing, because the store this report runs against withholds transactions; " +
			"TestMappingAgreesWithTheStore runs the same comparison on its own",
	}

	data, err := os.ReadFile(mappingDocument)
	if err != nil {
		evidence.Note = "the mapping document could not be read: " + err.Error()
		return evidence
	}
	mapping, err := kvtest.ParseMapping(data)
	if err != nil {
		evidence.Note = "the mapping document could not be parsed: " + err.Error()
		return evidence
	}

	store, err := Open(tb.Context(), h.config())
	if err != nil {
		evidence.Note = "a store could not be opened to compare the document against: " + err.Error()
		return evidence
	}
	tb.Cleanup(func() { _ = store.Close() })

	problems := append(mapping.Problems(), mapping.Disagreements(mappingDocument, iqkvs.Inspect(store))...)
	if len(problems) > 0 {
		evidence.Note = strings.Join(problems, "; ")
		return evidence
	}
	evidence.Passed = true
	return evidence
}

// liveStores is every store this report built, so that the connections they
// hold can be counted together.
//
// The toolkit's leak check takes a process-wide number before it builds a store
// and again after it closes one, and compares them. A driver that reported only
// its latest store would make the first of those two numbers meaningless.
type liveStores struct {
	mu    sync.Mutex
	built []*Store
}

// track records a store and returns it.
func (l *liveStores) track(store iqkvs.Store) *Store {
	concrete, ok := store.(*Store)
	if !ok {
		panic("iqkvs/etcd: the driver report factory built something other than this driver's store")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.built = append(l.built, concrete)
	return concrete
}

// connections sums what the tracked stores still hold. A closed store holds
// none, so the sum falls as stores are closed.
func (l *liveStores) connections() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := 0
	for _, store := range l.built {
		if n := store.OpenConnections(); n > 0 {
			total += n
		}
	}
	return total
}

// construction is how item 1 reaches this driver's constructors.
func construction(tb testing.TB, h *harness) *kvtest.Construction {
	tb.Helper()
	// The store the two printing checks drive, built once here rather than
	// inside either of them. It needs a cluster of its own with authentication
	// turned on, which is the most expensive thing this package does, and both
	// checks need the same one: the second is about a value reached through the
	// first's store.
	authenticated := authenticatedStore(tb)
	return &kvtest.Construction{
		Valid: func(tb testing.TB) (iqkvs.Store, error) {
			store, err := Open(tb.Context(), h.config())
			if store == nil {
				// A typed nil in an interface is not nil, and the check this
				// feeds is precisely about the constructor never returning a
				// store and an error together.
				return nil, err
			}
			tb.Cleanup(func() { _ = store.Close() })
			return store, err
		},
		Invalid: invalidConfigurations(h),
		Render: func() string {
			return Config{
				Endpoints: []string{"etcd.example:2379"},
				Username:  testUsername,
				Password:  testPassword,
				Prefix:    "/app/",
				TLS: driverutil.TLS{
					Enabled:      true,
					ServerName:   "etcd.example",
					ClientKeyPEM: []byte(testPassword),
				},
			}.String()
		},
		Secrets: []string{testPassword},
		Logged: func(tb testing.TB, logger *slog.Logger) error {
			return loggedLifecycle(tb, h, logger)
		},
		Printed: func(tb testing.TB) []kvtest.Printable {
			return printedValues(tb, authenticated)
		},
		PrintsASecret: []kvtest.KnownLeak{{
			Name: "TheClientTheEscapeHatchReturns",
			Why: "Store.Client, Store.Unwrap and Store.NativeClient all return go.etcd.io/etcd/client/v3's own *clientv3.Client, " +
				"which carries the credential twice: in its exported Username and Password fields, and in the clientv3.Config it " +
				"keeps by value in an unexported one, which package fmt prints just as readily. A printer walking that struct writes " +
				"both, no method in this repository can answer for a type it does not declare, and the three things that look like " +
				"fixes are each worse than the warning, for which doc.go's escape hatch section and MAPPING.md are the long form",
			Build: func(tb testing.TB) any { return authenticated.Client() },
		}},
		Unreachable: unreachableStore,
		// clientv3.New does not dial, so the whole of Open's input and output
		// happens inside the one bounded check: the liveness read and the
		// probe, under the health timeout.
		Bound: 2 * unreachableBound,
	}
}

// loggedLifecycle opens a store with a logger from a configuration carrying
// every credential, and closes it.
//
// Against the harness's own cluster rather than a made-up address, because
// clientv3 resolves and dials its endpoints on the way out: a Close against a
// name nothing answers for does not return, which is what the first version of
// this hook found. The health check is disabled because what this decides is
// what the driver writes rather than what a cluster answered.
//
// No transport-security material, because Open validates the certificate and
// the key and this test has no usable pair, and no credential inside an
// endpoint, because Open refuses one there for exactly the reason this check
// exists: an address is printed in logs and in errors, and a credential in one
// travels with it. What is left is the password in the field the driver asks
// for it in, which is what the records are searched for.
//
// A nil logger means the store is opened with none, which is the half that
// decides the telemetry contract's defaults clause.
func loggedLifecycle(tb testing.TB, h *harness, logger *slog.Logger) error {
	tb.Helper()
	cfg := h.config()
	cfg.Username = testUsername
	cfg.Password = testPassword
	cfg.Prefix = uniquePrefix()
	cfg.DisableHealthCheck = true
	cfg.Logger = logger

	store, err := Open(tb.Context(), cfg)
	if err != nil {
		return err
	}
	return store.Close()
}

// authenticatedStore opens a store against a cluster of this test's own with
// authentication turned on.
//
// It is opened rather than assembled because the printing checks exist for what
// a caller holds: a caller holds what Open returned and prints that. The cluster
// wants the password, so the store really did authenticate with it and really is
// carrying it, which is what makes either check mean anything; a store built
// from a configuration with no password in it would pass the first whatever the
// driver did and would make the second decide nothing.
//
// It is built on the report's own goroutine rather than inside a subtest, and
// that is not a preference: starting a member may fail and the helper it uses
// reports that by skipping, which only the goroutine that owns the test may do.
func authenticatedStore(tb testing.TB) *Store {
	tb.Helper()
	h := newOwnHarness(tb)
	prefix := uniquePrefix()
	user := authenticate(tb, h, prefix)

	cfg := h.config()
	cfg.Prefix = prefix
	cfg.Username = user
	cfg.Password = testPassword
	store, err := Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening a store against a cluster that wants the password: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// printedValues are the values this driver builds that somebody may print.
//
// The list is what the check drives and there is nothing else it drives, which
// is why it is longer than the store and its configuration. An error a caller
// prints when a call fails, and an enumeration a caller prints while working
// out why it returned nothing, are both values this driver hands out and both
// were outside the list until a reader pointed out that the report's sentence
// was wider than its check. The one value that is still outside it is the
// native client, and that one is declared as a leak rather than left unsaid.
//
// The configuration goes in with the transport security material and a
// credential inside an endpoint, because those are the other two places a
// credential rides in this driver's configuration.
func printedValues(tb testing.TB, store *Store) []kvtest.Printable {
	tb.Helper()

	// An error this driver built itself, from a store that is holding the
	// credential. It is a refusal rather than a failure from the cluster
	// because a refusal's text is this driver's own, and the cluster's travels
	// through the scrub that TestScrubRemovesATruncatedCredential decides.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}

	rendered := Config{
		Endpoints: []string{"etcd.example:2379", "https://" + testUsername + ":" + testPassword + "@etcd.example:2379"},
		Username:  testUsername,
		Password:  testPassword,
		Prefix:    "/app/",
		TLS: driverutil.TLS{
			Enabled:       true,
			ServerName:    "etcd.example",
			ClientCertPEM: []byte(testPassword),
			ClientKeyPEM:  []byte(testPassword),
		},
	}
	return []kvtest.Printable{
		{Name: "TheStore", Value: store},
		// The same store from inside somebody else's type, where a printer
		// stops asking a value to describe itself and walks it instead. It is
		// the case the store's own String cannot cover and the pointer can.
		{Name: "TheStoreInsideAnotherType", Value: kvtest.Hidden(store)},
		{Name: "TheConfiguration", Value: rendered},
		{Name: "TheTransportSecurity", Value: rendered.TLS},
		{Name: "TheDescriptor", Value: store.Descriptor()},
		{Name: "TheDescriptorInsideAnotherType", Value: kvtest.Hidden(store.Descriptor())},
		{Name: "TheProbeReport", Value: store.ProbeReport()},
		{Name: "TheProbeReportInsideAnotherType", Value: kvtest.Hidden(store.ProbeReport())},
		{Name: "AnErrorTheStoreReturns", Value: refusal},
		{Name: "AnErrorTheStoreReturnsInsideAnotherType", Value: kvtest.Hidden(refusal)},
		// An enumeration keeps the store it came from, so a printer that walks
		// it is one pointer away from the configuration.
		{Name: "AnEnumeration", Value: store.Enumerate(tb.Context(), iqkvs.ScanOptions{Limit: 1})},
	}
}

// invalidConfigurations are the configurations this driver must refuse before
// it dials anything.
func invalidConfigurations(h *harness) []kvtest.InvalidConfig {
	open := func(cfg Config) func(testing.TB) (iqkvs.Store, error) {
		return func(tb testing.TB) (iqkvs.Store, error) {
			store, err := Open(tb.Context(), cfg)
			if store == nil {
				return nil, err
			}
			return store, err
		}
	}
	endpoint := shared.Endpoint()
	return []kvtest.InvalidConfig{
		{Name: "NoEndpoint", Open: open(Config{})},
		{Name: "AnEmptyEndpoint", Open: open(Config{Endpoints: []string{""}})},
		{
			Name: "AnEndpointCarryingACredential",
			Open: open(Config{Endpoints: []string{"https://user:" + testPassword + "@etcd.example:2379"}}),
		},
		{
			Name: "ALeaseStrategyThatDoesNotExist",
			Open: open(Config{Endpoints: []string{endpoint}, Leases: "whatever"}),
		},
		{
			Name: "AnApplicationProvidedLease",
			Open: open(Config{Endpoints: []string{endpoint}, Leases: LeaseProvided, LeaseID: 7}),
		},
		{
			Name: "ABatchReadFormThatDoesNotExist",
			Open: open(Config{Endpoints: []string{endpoint}, BatchReads: "whatever"}),
		},
		{
			Name: "ASkewBoundFinerThanTheClusterReports",
			Open: open(Config{Endpoints: []string{endpoint}, ClockSkewBound: 10 * time.Millisecond}),
		},
		{
			Name: "ANegativeTransactionLimit",
			Open: open(Config{Endpoints: []string{endpoint}, MaxTxnOps: -1}),
		},
		{
			Name: "TransportMaterialWithoutTransportSecurity",
			Open: open(Config{
				Endpoints: []string{endpoint},
				TLS:       driverutil.TLS{ServerName: "etcd.example"},
			}),
		},
		{
			Name: "VerificationOffWithoutTransportSecurity",
			Open: open(Config{
				Endpoints: []string{endpoint},
				TLS:       driverutil.TLS{InsecureSkipVerify: true},
			}),
		},
		{
			Name: "ACertificateThatCannotBeRead",
			Open: open(Config{
				Endpoints: []string{endpoint},
				TLS:       driverutil.TLS{Enabled: true, RootCAFile: "testdata/there-is-no-such-file.pem"},
			}),
		},
	}
}

// unreachableBound is how long each half of an Open against a server that never
// answers is allowed to take.
const unreachableBound = 500 * time.Millisecond

// unreachableStore opens against an address that accepts a connection and never
// answers, which is what measures the bound rather than asserting it.
//
// A refused connection would not: it returns at once, so a constructor with no
// bound at all would pass. A listener that is never accepted from leaves the
// connection in the kernel's backlog, so the dial succeeds and the first
// request waits, which is the shape the bound exists for.
func unreachableStore(tb testing.TB) (iqkvs.Store, error) {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	tb.Cleanup(func() { _ = listener.Close() })

	store, err := Open(tb.Context(), Config{
		Endpoints:     []string{listener.Addr().String()},
		DialTimeout:   unreachableBound,
		HealthTimeout: unreachableBound,
	})
	if store == nil {
		return nil, err
	}
	return store, err
}

// borrowed builds a store over a client the caller owns, and reports whether
// that client is still usable.
//
// It is the mechanisable half of the ownership rule: New borrows, so Close must
// leave the caller holding exactly what they lent.
func borrowed(tb testing.TB) (iqkvs.Store, func() bool) {
	tb.Helper()

	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{shared.Endpoint()},
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
	})
	if err != nil {
		tb.Fatalf("building a client to lend: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })

	store, err := New(tb.Context(), client, Config{Name: "borrowed", Prefix: uniquePrefix()})
	if err != nil {
		tb.Fatalf("opening a store over a borrowed client: %v", err)
	}
	usable := func() bool {
		_, err := client.Get(tb.Context(), "anything")
		return err == nil
	}
	return store, usable
}
