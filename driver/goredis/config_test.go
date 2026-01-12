package goredis

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// theTestPassword is the credential every check in this file looks for.
//
// It is long enough to be one the scrub is trying to hide, which is the
// condition that rule is written under, and it is distinctive enough that
// finding it in a rendering is unambiguous.
const theTestPassword = "a-password-nobody-may-print"

// describeRendering says what a rendering was and how long it came out,
// without printing it.
//
// It exists for one construction, which a reader found in about forty places in
// this tree:
//
//	if strings.Contains(got, secret) {
//		t.Errorf("... %q", got)
//	}
//
// The message fires exactly when the text under suspicion carries the
// credential, so quoting the text quotes a credential by construction. It is
// not a theoretical hole: disabling the redaction branch in
// internal/driverutil/render.go made four such messages print a whole
// configuration, each line carrying a password and a private key in clear. A
// test log is read by more people than a production log, so the telemetry contract's rule
// does not stop at production.
//
// What a reader needs instead of the text is which rendering it was, what
// produced it and how long it came out, which is enough to run the same line
// again under a debugger and look at the result themselves. The length is the
// part that tells a leak from an empty string, and it is the part a diff needs:
// a rendering that grew by the length of the credential is a redaction that did
// nothing.
func describeRendering(what, rendered string) string {
	return fmt.Sprintf("%s came out %d bytes long and is not printed here, because this failure fires exactly when it carries the credential", what, len(rendered))
}

// renderingFor quotes a rendering when it is safe to quote and describes it
// when it is not.
//
// It is the other half of [describeRendering], and it exists so that closing
// the leak does not cost every message its usefulness. Most of these checks
// have two failures behind one rendering: the credential survived, and a field
// an operator reads went missing. The second is an ordinary disagreement about
// text and a reader wants the text; the first must never print. So the text is
// searched for each credential the caller names, and it is quoted only when it
// carries none of them.
func renderingFor(what, rendered string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" && strings.Contains(rendered, secret) {
			return describeRendering(what, rendered)
		}
	}
	return fmt.Sprintf("%s is %q", what, rendered)
}

// firstDifference returns the byte at which two renderings first part company,
// or their common length when one is a prefix of the other.
//
// It is what a message about two renderings that must be identical can say
// instead of printing them. One of the two is a function of the credential, so
// whichever of them a reader would want to see is the one carrying it; the
// offset says where to look and how far in the redaction got before it stopped,
// and the two lengths beside it say whether the difference is a whole
// credential or one byte of it.
func firstDifference(a, b string) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// TestTheRenderingCarriesNoSecretOverEitherOwnership is the clause that holds
// whichever constructor was used.
//
// A program logs its configuration at startup and does so before it knows which
// constructor it is about to call, so the rendering has to be safe in both
// cases. Over an owned client the password is in the Config and must be
// replaced; over a borrowed one the constructor refuses a Config carrying it at
// all, and this decides that the refusal is a refusal rather than a silent
// ignore, which is the failure that would leave an operator believing a
// credential was in use when the client's own was.
func TestTheRenderingCarriesNoSecretOverEitherOwnership(t *testing.T) {
	cfg := Config{
		Addrs:    []string{"redis.example:6379"},
		Username: "acl-user",
		Password: theTestPassword,
		TLS: driverutil.TLS{
			Enabled:      true,
			ServerName:   "redis.example",
			ClientKeyPEM: []byte(theTestPassword),
		},
	}

	rendered := cfg.String()
	if strings.Contains(rendered, theTestPassword) {
		t.Errorf("the rendering carries the credential, which is in Config.Password and in TLS.ClientKeyPEM; %s",
			describeRendering("Config.String() over an owned client", rendered))
	}
	if !strings.Contains(rendered, driverutil.RedactedText) {
		t.Errorf("a password was set and nothing was redacted; %s",
			renderingFor("Config.String() over an owned client", rendered, theTestPassword))
	}
	if !strings.Contains(rendered, "acl-user") {
		t.Errorf("the rendering dropped the user name, which is not a secret and is what an operator reads; %s",
			renderingFor("Config.String() over an owned client", rendered, theTestPassword))
	}

	// The borrowed half. The same Config is refused by New, so the rendering
	// over a borrowed client is the rendering of a Config that carries no
	// credential at all.
	h := newHarness(t, configAnswers, defaultSettings())
	client := redis.NewClient(&redis.Options{Addr: h.server.Addr(), PoolSize: 1, MaxRetries: noRetries})
	t.Cleanup(func() { _ = client.Close() })

	_, err := New(t.Context(), client, cfg)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("New accepted a configuration describing how to dial: %v", err)
	}
	if strings.Contains(err.Error(), theTestPassword) {
		t.Errorf("New's refusal of a configuration describing how to dial carries the credential; %s",
			describeRendering("the refusal's message", err.Error()))
	}

	borrowed, err := New(t.Context(), client, Config{Name: "borrowed"})
	if err != nil {
		t.Fatalf("opening a store over a borrowed client: %v", err)
	}
	t.Cleanup(func() { _ = borrowed.Close() })
	if text := borrowed.cfg.String(); strings.Contains(text, theTestPassword) {
		t.Errorf("the borrowed store's configuration carries a credential although New was given one with no credential in it; %s",
			describeRendering("Config.String() over a borrowed client", text))
	}
}

// TestEveryFieldThatDescribesHowToDialIsRefusedOverABorrowedClient decides the
// rule one field at a time.
//
// A field that reaches nothing is how an operator comes to believe that
// transport security is on when it is the caller's client that decides, and the
// failure is silent: the store opens, the field is in the Config, and nothing
// reads it. So each is refused by name, and the table is what stops a field
// added later from being the one nobody refused.
func TestEveryFieldThatDescribesHowToDialIsRefusedOverABorrowedClient(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	client := redis.NewClient(&redis.Options{Addr: h.server.Addr(), PoolSize: 1, MaxRetries: noRetries})
	t.Cleanup(func() { _ = client.Close() })

	for _, row := range []struct {
		name string
		cfg  Config
	}{
		{"Addrs", Config{Addrs: []string{"elsewhere:6379"}}},
		{"Username", Config{Username: "u"}},
		{"Password", Config{Password: theTestPassword}},
		{"DB", Config{DB: 3}},
		{"Cluster", Config{Cluster: true}},
		{"SentinelMaster", Config{SentinelMaster: "mymaster"}},
		{"ReadFromReplicas", Config{ReadFromReplicas: true}},
		{"TLS", Config{TLS: driverutil.TLS{Enabled: true}}},
		{"DialTimeout", Config{DialTimeout: time.Second}},
		{"ReadTimeout", Config{ReadTimeout: time.Second}},
		{"WriteTimeout", Config{WriteTimeout: time.Second}},
		{"PoolSize", Config{PoolSize: 4}},
		{"MinIdleConns", Config{MinIdleConns: 2}},
		{"ClientName", Config{ClientName: "somebody"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			store, err := New(t.Context(), client, row.cfg)
			if err == nil {
				_ = store.Close()
				t.Fatalf("New accepted %s, which describes how to dial and reaches nothing over a borrowed client", row.name)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal of %s is %v rather than a caller mistake", row.name, err)
			}
			if !strings.Contains(err.Error(), row.name) && row.name != "TLS" {
				t.Errorf("the refusal of %s does not name the field: %v", row.name, err)
			}
		})
	}
}

// TestAnAddressWithNoPortGetsTheStandardOne decides the commonest thing
// anybody writes.
//
// The client library refuses an address with no port, and a connection string
// naming a host and nothing else is what people type. The IPv6 cases are here
// because a literal's own colons are not a port, and an implementation that
// looked for any colon would leave one address unchanged and mangle another.
func TestAnAddressWithNoPortGetsTheStandardOne(t *testing.T) {
	for _, row := range []struct{ in, want string }{
		{"localhost", "localhost:" + DefaultPort},
		{"localhost:6380", "localhost:6380"},
		{"[::1]", "[::1]:" + DefaultPort},
		{"[::1]:6380", "[::1]:6380"},
		{"", ""},
	} {
		if got := withDefaultPort(row.in); got != row.want {
			t.Errorf("%q became %q, want %q", row.in, got, row.want)
		}
	}
}

// TestTheDefaultsAreTheOnesTheOtherDriverHas decides the numbers that are the
// backend's rather than the client library's.
//
// A batch split at a different size, or an enumeration asking for a different
// COUNT, would make the two drivers hold different conversations with one
// server for one call. That is what B-RD-01 refuses to publish and what the
// cross-driver checks exist to catch, and it is cheaper to state here.
func TestTheDefaultsAreTheOnesTheOtherDriverHas(t *testing.T) {
	cfg := Config{Addrs: []string{"localhost"}}.normalise()
	if cfg.ScanBatchSize != DefaultScanBatchSize {
		t.Errorf("the default scan batch is %d", cfg.ScanBatchSize)
	}
	if cfg.MaxKeysPerRequest != DefaultMaxKeysPerRequest {
		t.Errorf("the default keys per request is %d", cfg.MaxKeysPerRequest)
	}
	// The numbers the other Redis driver publishes, written out rather than
	// imported: a driver module may not import the other driver, so what holds
	// the two together is the cross-driver comparison in the development module
	// and a statement here that says which numbers it is holding.
	if DefaultScanBatchSize != 256 || DefaultMaxKeysPerRequest != 1024 || DefaultPort != "6379" {
		t.Error("a default moved; the other Redis driver has 256, 1024 and 6379, and two drivers with different defaults hold different conversations with one server")
	}
}

// TestAnInvalidConfigurationIsRefusedBeforeAnythingIsDialled walks the
// configuration refusals a caller is owed before a socket is opened.
//
// A dial failure says nothing about which field was wrong, which is the whole
// reason Validate is exported and is called first.
func TestAnInvalidConfigurationIsRefusedBeforeAnythingIsDialled(t *testing.T) {
	for _, row := range []struct {
		name string
		cfg  Config
	}{
		{"NoAddress", Config{}},
		{"EmptyAddress", Config{Addrs: []string{""}}},
		{"ClusterAndSentinel", Config{Addrs: []string{"a:1"}, Cluster: true, SentinelMaster: "m"}},
		{"NegativeDatabase", Config{Addrs: []string{"a:1"}, DB: -1}},
		{"DatabaseOnACluster", Config{Addrs: []string{"a:1"}, Cluster: true, DB: 1}},
		{"ReplicaReadsWithoutACluster", Config{Addrs: []string{"a:1"}, ReadFromReplicas: true}},
		{"NegativeDialTimeout", Config{Addrs: []string{"a:1"}, DialTimeout: -1}},
		{"NegativeReadTimeout", Config{Addrs: []string{"a:1"}, ReadTimeout: -1}},
		{"NegativePoolSize", Config{Addrs: []string{"a:1"}, PoolSize: -1}},
		{"NegativeScanBatch", Config{Addrs: []string{"a:1"}, ScanBatchSize: -1}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if err := row.cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the configuration was refused with %v", err)
			}
		})
	}
}

// TestTheConnectionStringCarriesTheCredentialAndTheDumpDoesNot decides the
// condition this driver's configuration stopped writing its password under.
//
// A Config answers encoding/json with its description rather than with its
// fields, because a program that dumps its whole configuration as JSON at
// startup reaches none of the printing methods and package encoding/json would
// have written the password as a string. What that gives up is a JSON round
// trip through this type, and what it must not give up is the way a
// configuration is actually written down and read back, which is a connection
// string. So the two are decided together: the credential survives the one and
// not the other.
func TestTheConnectionStringCarriesTheCredentialAndTheDumpDoesNot(t *testing.T) {
	u, err := dsn.Parse("redis://acl-user:" + theTestPassword + "@redis.example:6379")
	if err != nil {
		t.Fatalf("parsing a connection string carrying a credential: %v", err)
	}
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		t.Fatalf("building a configuration from it: %v", err)
	}
	if cfg.Password != theTestPassword {
		t.Error("the connection string's credential did not reach the configuration, so nothing can authenticate with it")
	}
	if cfg.Username != "acl-user" {
		t.Errorf("the connection string's user did not reach the configuration: %q", cfg.Username)
	}

	dumped, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("encoding the configuration as JSON: %v", err)
	}
	if strings.Contains(string(dumped), theTestPassword) {
		t.Errorf("the encoded configuration carries the credential; %s",
			describeRendering("json.Marshal of the configuration", string(dumped)))
	}
	if !strings.Contains(string(dumped), driverutil.RedactedText) {
		t.Errorf("a password was set and the encoded configuration has no marker where it was; %s",
			renderingFor("json.Marshal of the configuration", string(dumped), theTestPassword))
	}
}
