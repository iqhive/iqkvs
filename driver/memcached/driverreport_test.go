package memcached

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// The credentials the driver report hands over as the values that must
// appear in no rendering and in no error. They are test values and they are
// here so that the check has something specific to look for.
const (
	reportPassword = "correct-horse-battery-staple"
	reportUsername = "driver-report-user"
)

// TestDriverReport runs the fifteen-item report over every protocol.
//
// The report is the evidence: it prints every item with the check that decided
// it, prints the items nobody mechanised as unchecked rather than as passed,
// and fails the build when a mechanised item fails. It runs four times, because
// the four variants are four descriptors and four method sets, and an item
// decided against one of them is not decided against the others.
//
// What decides the items here is the in-process server, which is a real socket
// speaking three real protocols and is not a memcached. The items that need one
// are named in MAPPING.md's last table and in this checkpoint's record.
func TestDriverReport(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			subject := kvtest.Subject{
				Name:    driverName,
				Tier:    kvtest.Tier1,
				Factory: h.factory(),
				Conformance: []kvtest.Option{
					kvtest.WithClock(clock{server: h.server}),
				},
				// The in-process server is a backend: it listens on a socket,
				// answers three protocols and can be made to fail. It is not a
				// memcached, and the difference is recorded rather than hidden
				// behind this flag.
				Connected:       true,
				Construction:    h.construction(t),
				Borrowed:        h.borrowed,
				OpenConnections: func() int { return h.openConnections() },
				Package:         ".",
				Doc:             "doc.go",
				FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
					Package: "../../dsn",
					Target:  "FuzzParseNeverPanics",
					Covers:  "the shared connection-string parser this driver's grammar is read by",
				}},
				ReportPath: "testdata/driver-report-" + string(protocol) + ".txt",
			}
			if protocol != ProtocolAdapter {
				// Only one variant has a client somebody else's code could have
				// built, so only one can be lent one. The item prints as
				// undecided for the other three rather than as passed.
				subject.Borrowed = nil
			}
			// The toolkit's mapping gate compares one document with one
			// descriptor, and this driver has four descriptors. The document
			// describes the default, so the gate runs for that variant and the
			// other three are decided by the per-protocol gate beside it, which
			// holds each variant's column and every refusal to the store that
			// is running. Naming it as evidence is what keeps the item from
			// printing as passed on the strength of a run against a different
			// store.
			// Item 9 is two checks here, and between them they decide every
			// clause of it that is not a judgement. The toolkit's own
			// undecided line for this item says that no check there reads the
			// example, which stays true of the toolkit; these are what read it
			// in this package.
			subject.Evidence = append(subject.Evidence, kvtest.Evidence{
				Item:   9,
				By:     "TestTheExampleImportsNothingACallerCannotImport",
				Passed: true,
				Note:   "it decides that every import in the package's runnable example is one a program outside this repository may write, which the compiler cannot decide here because this package sits under the import path whose internals it would reach",
			}, kvtest.Evidence{
				Item:   9,
				By:     "TestTheExampleShowsWhatASecureConfigurationNeeds",
				Passed: true,
				Note:   "it reads the example's source and decides that transport security is on, that the field which turns verification off is not in it, that both bounds are set and that a strict Require is called before the store is used; the item's bounded scan is not in the example because this backend has no enumeration to bound, and whether the example is one a person should copy is still a judgement nobody mechanises",
			})
			switch protocol {
			case ProtocolMeta:
				subject.Mapping = mappingPath
			default:
				subject.Evidence = append(subject.Evidence, kvtest.Evidence{
					Item:   15,
					By:     "TestMappingAgreesWithEveryProtocol",
					Passed: true,
					Note:   "the document describes the default variant, so the toolkit's gate runs against that one; this variant's column of the per-protocol table, and every capability the document refuses, are held to this store by the driver's own gate",
				})
			}
			kvtest.DriverReport(t, subject)
		})
	}
}

// openConnections reports the connections the last store opened by this harness
// holds.
//
// It is a closure over the server rather than over a store, because the report
// opens and closes several and asks this on either side of a Close. Counting
// what the server has accepted and not seen closed is the same number from the
// other end of the same socket, and it is the only end a test can see for every
// variant.
func (h *harness) openConnections() int {
	return h.server.openConnections()
}

// construction is how item 1 reaches this driver's constructors.
func (h *harness) construction(tb testing.TB) *kvtest.Construction {
	tb.Helper()
	// One certificate for the whole report, because the key named as a secret
	// has to be the key the printed store is holding. Generating one in each
	// place would name a credential no value carries, and every check looking
	// for it would pass by looking for the wrong thing.
	certPEM, keyPEM := reportCertificate(tb)
	return &kvtest.Construction{
		Valid: func(tb testing.TB) (iqkvs.Store, error) {
			h.server.Reset()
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
		Invalid: h.invalidConfigurations(),
		Render: func() string {
			return Config{
				Addrs:    []string{"cache.example:11211"},
				Protocol: ProtocolMeta,
				Username: reportUsername,
				Password: reportPassword,
				TLS: driverutil.TLS{
					Enabled:      true,
					ServerName:   "cache.example",
					ClientKeyPEM: []byte(reportPassword),
				},
			}.String()
		},
		Secrets: []string{reportPassword, string(keyPEM)},
		Logged: func(tb testing.TB, logger *slog.Logger) error {
			return loggedLifecycle(tb, logger, certPEM, keyPEM)
		},
		Printed: func(tb testing.TB) []kvtest.Printable {
			return printedValues(tb, certPEM, keyPEM)
		},
		Unreachable: unreachableStore,
		// Open dials under one bound and then pings and probes under another,
		// so the whole of it is twice the number the configuration names.
		Bound: 2 * unreachableBound,
	}
}

// reportCertificate builds a client certificate and its key, valid for an hour,
// which is longer than any test run and short enough that a copy left behind is
// worth nothing.
//
// It is generated rather than made up because the constructor parses the pair
// before it keeps it, so a store carrying key material is a store carrying key
// material that is real.
//
// The key it returns is the second credential the report looks for, and for
// this driver it is the only one a store can be holding: a configuration naming
// a user or a password is refused outright, because no variant of this driver
// authenticates yet.
func reportCertificate(tb testing.TB) (certPEM, keyPEM []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs memcached test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		tb.Fatalf("signing the certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		tb.Fatalf("encoding the key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// loggedLifecycle opens a store with a logger from a configuration carrying
// every credential, and closes it.
//
// With the health check disabled and against an address nothing is listening
// on, which is what the printing check beside it already does for the same
// reason: the records this decides are the attributes the driver writes, and
// those are the same whether a server answered or not.
//
// A nil logger means the store is opened with none, which is the half that
// decides the telemetry contract's defaults clause.
func loggedLifecycle(tb testing.TB, logger *slog.Logger, certPEM, keyPEM []byte) error {
	tb.Helper()
	// No user name and no password: this driver refuses them outright, because
	// no variant of it authenticates yet and a credential it would send
	// nowhere is a configuration mistake rather than a secret to protect. What
	// is left is the client key, which is the other value this driver names as
	// a secret and the one a struct printer renders as a list of numbers.
	store, err := Open(tb.Context(), Config{
		Addrs:    []string{"cache.example:11211"},
		Protocol: ProtocolMeta,
		TLS: driverutil.TLS{
			Enabled:       true,
			ServerName:    "cache.example",
			ClientCertPEM: certPEM,
			ClientKeyPEM:  keyPEM,
		},
		DisableHealthCheck: true,
		Logger:             logger,
	})
	if err != nil {
		return err
	}
	return store.Close()
}

// printedValues are the values this driver builds that somebody may print.
//
// The list is what the check drives and there is nothing else it drives, which
// is why it is longer than the store and its configuration. The native client
// the escape hatch returns and an error a caller prints when a call is refused
// are both values this driver hands out, and both were outside the list until a
// reader observed that the report's sentence was wider than its check. The
// client is in it rather than declared unprotectable, which is the difference
// between this driver and the etcd one: three of the four variants' clients are
// this package's own types, and the fourth belongs to a library that keeps
// nothing to leak.
//
// The store is opened rather than assembled, because the check exists for what
// a caller holds. It is opened without its health check, which is the one way
// to hold a store carrying a client certificate without a server that speaks
// transport security: the constructor still parses the pair and still keeps it,
// which is all this check needs, and it reaches nothing.
//
// The configuration goes in beside it carrying a password as well, which no
// store of this driver can be holding and which a caller can still assemble and
// print.
func printedValues(tb testing.TB, certPEM, keyPEM []byte) []kvtest.Printable {
	tb.Helper()
	store, err := Open(tb.Context(), Config{
		Addrs:    []string{"cache.example:11211"},
		Protocol: ProtocolMeta,
		TLS: driverutil.TLS{
			Enabled:       true,
			ServerName:    "cache.example",
			ClientCertPEM: certPEM,
			ClientKeyPEM:  keyPEM,
		},
		DisableHealthCheck: true,
	})
	if err != nil {
		tb.Fatalf("opening a store holding a client certificate: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })

	cfg := Config{
		Addrs:    []string{"cache.example:11211"},
		Protocol: ProtocolMeta,
		Username: reportUsername,
		Password: reportPassword,
		TLS: driverutil.TLS{
			Enabled:       true,
			ServerName:    "cache.example",
			ClientCertPEM: certPEM,
			ClientKeyPEM:  keyPEM,
		},
	}
	// A refusal this driver decides for itself, from the store that is holding
	// the key material. It is refused before anything is sent, which is what
	// lets a store with no reachable server produce one.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}

	return []kvtest.Printable{
		{Name: "TheStore", Value: store},
		// The same store from inside somebody else's type, where a printer
		// stops asking a value to describe itself and walks it instead. It is
		// the case the store's own String cannot cover and the pointer can.
		{Name: "TheStoreInsideAnotherType", Value: kvtest.Hidden(store)},
		{Name: "TheConfiguration", Value: cfg},
		{Name: "TheTransportSecurity", Value: cfg.TLS},
		{Name: "TheDescriptor", Value: store.Descriptor()},
		{Name: "TheDescriptorInsideAnotherType", Value: kvtest.Hidden(store.Descriptor())},
		{Name: "TheProbeReport", Value: store.ProbeReport()},
		{Name: "TheProbeReportInsideAnotherType", Value: kvtest.Hidden(store.ProbeReport())},
		{Name: "TheNativeClientTheEscapeHatchReturns", Value: store.Client()},
		{Name: "TheNativeClientInsideAnotherType", Value: kvtest.Hidden(store.Client())},
		{Name: "AnErrorTheStoreReturns", Value: refusal},
		{Name: "AnErrorTheStoreReturnsInsideAnotherType", Value: kvtest.Hidden(refusal)},
	}
}

// invalidConfigurations are the configurations this driver must refuse before
// it dials anything.
func (h *harness) invalidConfigurations() []kvtest.InvalidConfig {
	open := func(cfg Config) func(testing.TB) (iqkvs.Store, error) {
		return func(tb testing.TB) (iqkvs.Store, error) {
			store, err := Open(tb.Context(), cfg)
			if store == nil {
				return nil, err
			}
			return store, err
		}
	}
	valid := func() Config { return Config{Addrs: []string{h.server.Addr()}} }
	withField := func(fn func(*Config)) Config {
		cfg := valid()
		fn(&cfg)
		return cfg
	}

	return []kvtest.InvalidConfig{
		{Name: "NoAddress", Open: open(Config{})},
		{Name: "EmptyAddress", Open: open(Config{Addrs: []string{""}})},
		{
			Name: "ProtocolThisDriverDoesNotHave",
			Open: open(withField(func(c *Config) { c.Protocol = "rest" })),
		},
		{
			Name: "KeyEncodingThisDriverDoesNotHave",
			Open: open(withField(func(c *Config) { c.KeyEncoding = "rot13" })),
		},
		{
			Name: "CredentialsNoVariantSends",
			Open: open(withField(func(c *Config) { c.Password = reportPassword })),
		},
		{
			Name: "NegativeTimeout",
			Open: open(withField(func(c *Config) { c.Timeout = -time.Second })),
		},
		{
			Name: "ItemSizeLimitLargerThanAnyItem",
			Open: open(withField(func(c *Config) { c.MaxValueBytes = 1 << 40 })),
		},
		{
			Name: "TransportMaterialWithoutTransportSecurity",
			Open: open(withField(func(c *Config) { c.TLS = driverutil.TLS{ServerName: "cache.example"} })),
		},
		{
			Name: "VerificationOffWithoutTransportSecurity",
			Open: open(withField(func(c *Config) { c.TLS = driverutil.TLS{InsecureSkipVerify: true} })),
		},
		{
			Name: "CertificateThatCannotBeRead",
			Open: open(withField(func(c *Config) {
				c.TLS = driverutil.TLS{Enabled: true, RootCAFile: "testdata/there-is-no-such-file.pem"}
			})),
		},
	}
}

// unreachableBound is how long each half of an Open against a server that never
// answers is allowed to take.
const unreachableBound = 300 * time.Millisecond

// unreachableStore opens against an address that accepts a connection and never
// answers, which is what measures the bound rather than asserting it.
//
// A refused connection would not: it returns at once, so a constructor with no
// bound at all would pass. A listener that is never accepted from leaves the
// connection in the kernel's backlog, so the dial succeeds and the first command
// waits, which is the shape the bound exists for.
func unreachableStore(tb testing.TB) (iqkvs.Store, error) {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	tb.Cleanup(func() { _ = listener.Close() })

	store, err := Open(tb.Context(), Config{
		Addrs:         []string{listener.Addr().String()},
		Timeout:       unreachableBound,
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
// leave the caller holding exactly what they lent. Only the adapter can be
// lent one, because it is the only variant whose client somebody else's code
// could have built.
func (h *harness) borrowed(tb testing.TB) (iqkvs.Store, func() bool) {
	tb.Helper()
	h.server.Reset()

	// The client dials through this test's own function, because a ping is not
	// enough to decide the rule: the maintained client dials again when its
	// pool is empty, so a client whose connections were closed underneath it
	// pings exactly as well as one nobody touched. What a caller loses when a
	// store closes a client it only borrowed is the connections that client was
	// holding, and this is the only side those are visible from.
	held := &heldConnections{}
	client := memcache.New(h.server.Addr())
	client.Timeout = 5 * time.Second
	client.DialContext = held.dial
	tb.Cleanup(func() { _ = client.Close() })

	store, err := New(tb.Context(), client, Config{
		Addrs:   []string{h.server.Addr()},
		Timeout: 5 * time.Second,
		Name:    "borrowed",
	})
	if err != nil {
		tb.Fatalf("opening a store over a borrowed client: %v", err)
	}
	usable := func() bool {
		if err := client.Ping(); err != nil {
			return false
		}
		_, closed := held.counts()
		return closed == 0
	}
	return store, usable
}
