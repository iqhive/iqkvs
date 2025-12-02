package redis

import (
	"github.com/alicebob/miniredis/v2"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/redis/rueidis"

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

// TestDriverReport runs the fifteen-item report over this driver.
//
// The report is the evidence: it prints every item with the check that decided
// it, prints the items nobody mechanised as unchecked rather than as passed,
// and fails the build when a mechanised item fails. What decides the items here
// is an in-process Redis, which is a real server over a real socket and is not
// the pinned container the phase's integration run uses; the items that need
// one are named in the report's own undecided lines and in this checkpoint's
// record.
func TestDriverReport(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	kvtest.DriverReport(t, kvtest.Subject{
		Name:    driverName,
		Tier:    kvtest.Tier1,
		Factory: h.factory(),
		Conformance: []kvtest.Option{
			kvtest.WithClock(clock{server: h.server}),
			// Item 4's Typed nesting needs it, and this driver is the first
			// store to reach the reason. The toolkit's typed wrapper is
			// instantiated over []byte, and its CompareAndSwap then has
			// exactly the portable signature, so the wrapper satisfies
			// CompareAndSwapper whatever the store beneath it does. A driver
			// that claims no version, which this one does not until criterion 34 is
			// settled, therefore produces a nesting whose method set advertises
			// a capability its descriptor does not. That is the second of the
			// two cases this option is documented for, a wrapper that must
			// satisfy an interface it forwards conditionally, and it is the
			// wrapper's shape rather than anything this driver decides.
			//
			// It costs the nested runs their descriptor-consistency check, so
			// TestNestedConformance beside this runs the three nestings that do
			// not need the option without it.
			kvtest.AllowDeclaredUnsupported(),
		},
		// An in-process Redis is a backend: it listens on a socket, answers the
		// protocol and can be made to fail. It is not the pinned server the
		// integration run uses, and the difference is recorded rather than
		// hidden behind this flag.
		Connected:       true,
		Construction:    h.construction(t),
		Borrowed:        h.borrowed,
		OpenConnections: func() int { return h.server.Server().ClientsLen() },
		Package:         ".",
		Doc:             "doc.go",
		Mapping:         "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			Package: "../../dsn",
			Target:  "FuzzParseNeverPanics",
			Covers:  "the shared connection-string parser this driver's grammar is read by",
		}},
		ReportPath: "testdata/driver-report.txt",
	})
}

// construction is how item 1 reaches this driver's constructors.
func (h *harness) construction(tb testing.TB) *kvtest.Construction {
	tb.Helper()
	return &kvtest.Construction{
		Valid: func(tb testing.TB) (iqkvs.Store, error) {
			h.server.FlushAll()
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
				Addrs:    []string{"redis.example:6379"},
				Username: reportUsername,
				Password: reportPassword,
				TLS: driverutil.TLS{
					Enabled:      true,
					ServerName:   "redis.example",
					ClientKeyPEM: []byte(reportPassword),
				},
			}.String()
		},
		Secrets:     []string{reportPassword},
		Printed:     printedValues,
		Logged:      loggedLifecycle,
		Unreachable: unreachableStore,
		// Open dials under one bound and then pings and probes under another,
		// so the whole of it is twice the number the configuration names.
		Bound: 2 * unreachableBound,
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
	return []kvtest.InvalidConfig{
		{
			Name: "NoAddress",
			Open: open(Config{}),
		},
		{
			Name: "NegativeDatabase",
			Open: open(Config{Addrs: []string{h.server.Addr()}, DB: -1}),
		},
		{
			Name: "DatabaseOnACluster",
			Open: open(Config{Addrs: []string{h.server.Addr()}, Cluster: true, DB: 3}),
		},
		{
			Name: "ReplicaReadsWithoutACluster",
			Open: open(Config{Addrs: []string{h.server.Addr()}, ReadFromReplicas: true}),
		},
		{
			Name: "TransportMaterialWithoutTransportSecurity",
			Open: open(Config{
				Addrs: []string{h.server.Addr()},
				TLS:   driverutil.TLS{ServerName: "redis.example"},
			}),
		},
		{
			Name: "VerificationOffWithoutTransportSecurity",
			Open: open(Config{
				Addrs: []string{h.server.Addr()},
				TLS:   driverutil.TLS{InsecureSkipVerify: true},
			}),
		},
		{
			Name: "CertificateThatCannotBeRead",
			Open: open(Config{
				Addrs: []string{h.server.Addr()},
				TLS:   driverutil.TLS{Enabled: true, RootCAFile: "testdata/there-is-no-such-file.pem"},
			}),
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
// connection in the kernel's backlog, so the dial succeeds and the handshake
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
func (h *harness) borrowed(tb testing.TB) (iqkvs.Store, func() bool) {
	tb.Helper()
	h.server.FlushAll()

	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{h.server.Addr()},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		tb.Fatalf("building a client to lend: %v", err)
	}
	tb.Cleanup(client.Close)

	store, err := New(tb.Context(), client, Config{Name: "borrowed"})
	if err != nil {
		tb.Fatalf("opening a store over a borrowed client: %v", err)
	}
	usable := func() bool {
		return client.Do(tb.Context(), client.B().Ping().Build()).Error() == nil
	}
	return store, usable
}

func reportConfig(addr string) Config {
	return Config{
		Addrs:               []string{addr},
		Username:            reportUsername,
		Password:            reportPassword,
		Name:                "driver-report",
		DialTimeout:         time.Second,
		HealthTimeout:       time.Second,
		PipelineConnections: 1,
	}
}

func printedValues(tb testing.TB) []kvtest.Printable {
	tb.Helper()
	server := miniredis.RunT(tb)
	server.RequireUserAuth(reportUsername, reportPassword)

	store, err := Open(tb.Context(), reportConfig(server.Addr()))
	if err != nil {
		tb.Fatalf("opening a store against a server that wants the password: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })

	cfg := reportConfig("redis.example:6379")
	cfg.TLS = driverutil.TLS{
		Enabled:       true,
		ServerName:    "redis.example",
		ClientCertPEM: []byte(reportPassword),
		ClientKeyPEM:  []byte(reportPassword),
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
	}
}

func loggedLifecycle(tb testing.TB, logger *slog.Logger) error {
	tb.Helper()
	server := miniredis.RunT(tb)
	server.RequireUserAuth(reportUsername, reportPassword)

	cfg := reportConfig(server.Addr())
	cfg.Logger = logger
	store, err := Open(tb.Context(), cfg)
	if err != nil {
		return err
	}
	return store.Close()
}
