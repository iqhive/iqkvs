package etcd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Every duration and count Validate bounds is refused when negative, by the
// field's name, before anything is dialled.
func TestValidateRefusesEveryNegative(t *testing.T) {
	t.Parallel()
	base := Config{Endpoints: []string{"localhost:2379"}}
	if err := base.Validate(); err != nil {
		t.Fatalf("the base configuration is refused: %v", err)
	}
	for field, adjust := range map[string]func(*Config){
		"DialTimeout":          func(c *Config) { c.DialTimeout = -time.Second },
		"KeepAlive":            func(c *Config) { c.KeepAlive = -time.Second },
		"KeepAliveTimeout":     func(c *Config) { c.KeepAliveTimeout = -time.Second },
		"AutoSyncInterval":     func(c *Config) { c.AutoSyncInterval = -time.Second },
		"LeaseBucket":          func(c *Config) { c.LeaseBucket = -time.Second },
		"LeaseHybridThreshold": func(c *Config) { c.LeaseHybridThreshold = -time.Second },
		"MinLeaseTTL":          func(c *Config) { c.MinLeaseTTL = -time.Second },
		"ClockSkewBound":       func(c *Config) { c.ClockSkewBound = -time.Second },
		"HealthTimeout":        func(c *Config) { c.HealthTimeout = -time.Second },
		"ScanBatchSize":        func(c *Config) { c.ScanBatchSize = -1 },
		"MaxKeysPerRequest":    func(c *Config) { c.MaxKeysPerRequest = -1 },
		"MaxTxnOps":            func(c *Config) { c.MaxTxnOps = -1 },
		"MaxRequestBytes":      func(c *Config) { c.MaxRequestBytes = -1 },
		"CASAttempts":          func(c *Config) { c.CASAttempts = -1 },
		"BatchConcurrency":     func(c *Config) { c.BatchConcurrency = -1 },
		"LeaseID":              func(c *Config) { c.LeaseID = 7 },
	} {
		t.Run(field, func(t *testing.T) {
			cfg := base
			adjust(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("Validate returned %v, want ErrInvalidArgument", err)
			}
			// A refusal renders as the field's name, a space and the
			// reason, so the space keeps KeepAlive from matching a refusal
			// of KeepAliveTimeout.
			if !strings.Contains(err.Error(), field+" ") {
				t.Errorf("the refusal does not name %s: %v", field, err)
			}
		})
	}
}

// An endpoint scheme that would make the client library dial without TLS is
// refused: http:// under TLS.Enabled, which the library obeys over the TLS
// configuration, and http:// beside https://, where the first endpoint's
// scheme decides for all of them. The schemes that cannot lose TLS pass.
func TestValidateRefusesASchemeThatDropsTLS(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		endpoints []string
		tlsOn     bool
		refused   bool
	}{
		{"HTTPUnderTLS", []string{"http://etcd.example:2379"}, true, true},
		{"HTTPUnderTLSInCapitals", []string{"HTTP://etcd.example:2379"}, true, true},
		{"HTTPAfterAPlainEndpointUnderTLS", []string{"etcd-1:2379", "http://etcd-2:2379"}, true, true},
		{"HTTPBesideHTTPS", []string{"http://etcd-1:2379", "https://etcd-2:2379"}, false, true},
		{"HTTPWithoutTLS", []string{"http://etcd.example:2379"}, false, false},
		{"HTTPSUnderTLS", []string{"https://etcd.example:2379"}, true, false},
		{"HTTPSWithoutTLS", []string{"https://etcd.example:2379"}, false, false},
		{"NoSchemeUnderTLS", []string{"etcd.example:2379"}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Endpoints: tc.endpoints}
			if tc.tlsOn {
				cfg.TLS = driverutil.TLS{Enabled: true}
			}
			err := cfg.Validate()
			if tc.refused {
				if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "Endpoints ") {
					t.Fatalf("Validate returned %v, want a refusal of Endpoints", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate refused a configuration that cannot lose TLS: %v", err)
			}
		})
	}
}

// An endpoint that names only a host gets etcd's client port; one that names
// a port or a scheme is left as it was, and an IPv6 literal's own colons are
// not taken for a port.
func TestEndpointsGetTheDefaultPort(t *testing.T) {
	t.Parallel()
	cfg := Config{Endpoints: []string{
		"etcd.example", "etcd.example:1234", "[::1]", "[::1]:1234", "http://etcd.example", "[::1",
	}}.normalise()
	want := []string{
		"etcd.example:" + DefaultPort, "etcd.example:1234", "[::1]:" + DefaultPort, "[::1]:1234",
		"http://etcd.example", "[::1",
	}
	if !slices.Equal(cfg.Endpoints, want) {
		t.Errorf("the endpoints became %q, want %q", cfg.Endpoints, want)
	}
}

// The options set what they name, and a %#v rendering is the redacted one.
func TestOptionsSetWhatTheyName(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	cfg := Config{Endpoints: []string{"localhost:2379"}}.apply([]Option{
		WithPrefix("/app"), WithLogger(logger),
	})
	if cfg.Prefix != "/app" || cfg.Logger != logger {
		t.Errorf("the options gave prefix %q and logger %p", cfg.Prefix, cfg.Logger)
	}

	secret := Config{Endpoints: []string{"someone:" + testPassword + "@etcd.example:2379"}, Password: testPassword}
	if got := fmt.Sprintf("%#v", secret); strings.Contains(got, testPassword) {
		t.Errorf("a %%#v rendering of %d bytes holds the password", len(got))
	}
	if got := secret.GoString(); got != secret.String() {
		t.Errorf("GoString and String disagree: %d and %d bytes", len(got), len(secret.String()))
	}
}

// Every option a connection string carries, in its user information, hosts,
// path and query, reaches its field, and a value that is not of the option's
// type is refused rather than ignored.
func TestConnectionStringsSetEveryOption(t *testing.T) {
	t.Parallel()
	u, err := dsn.Parse("etcd://someone:" + testPassword + "@etcd-a:2379,etcd-b:2379/app?name=edge&serializable=true" +
		"&leases=hybrid&leasebucket=20s" +
		"&leasehybrid=40s&minleasettl=5s&clockskew=2s&dialtimeout=3s&keepalive=4s&keepalivetimeout=6s" +
		"&autosync=7s&rejectoldcluster=true&healthtimeout=8s&disablehealthcheck=true&probe=true" +
		"&allowflush=true&batchreads=transaction&batchconcurrency=3&scanbatch=50&maxperrequest=60" +
		"&maxtxnops=10&maxrequestbytes=2MiB&casattempts=9")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		field string
		ok    bool
	}{
		{"Endpoints", slices.Equal(cfg.Endpoints, []string{"etcd-a:2379", "etcd-b:2379"})},
		{"Username", cfg.Username == "someone"},
		{"Password", cfg.Password == testPassword},
		{"Prefix", cfg.Prefix == "/app"},
		{"Name", cfg.Name == "edge"},
		{"Serializable", cfg.Serializable},
		{"Leases", cfg.Leases == LeaseHybrid},
		{"LeaseBucket", cfg.LeaseBucket == 20*time.Second},
		{"LeaseHybridThreshold", cfg.LeaseHybridThreshold == 40*time.Second},
		{"MinLeaseTTL", cfg.MinLeaseTTL == 5*time.Second},
		{"ClockSkewBound", cfg.ClockSkewBound == 2*time.Second},
		{"DialTimeout", cfg.DialTimeout == 3*time.Second},
		{"KeepAlive", cfg.KeepAlive == 4*time.Second},
		{"KeepAliveTimeout", cfg.KeepAliveTimeout == 6*time.Second},
		{"AutoSyncInterval", cfg.AutoSyncInterval == 7*time.Second},
		{"RejectOldCluster", cfg.RejectOldCluster},
		{"HealthTimeout", cfg.HealthTimeout == 8*time.Second},
		{"DisableHealthCheck", cfg.DisableHealthCheck},
		{"ProbeServer", cfg.ProbeServer != nil && *cfg.ProbeServer},
		{"AllowFlush", cfg.AllowFlush},
		{"BatchReads", cfg.BatchReads == BatchReadTransaction},
		{"BatchConcurrency", cfg.BatchConcurrency == 3},
		{"ScanBatchSize", cfg.ScanBatchSize == 50},
		{"MaxKeysPerRequest", cfg.MaxKeysPerRequest == 60},
		{"MaxTxnOps", cfg.MaxTxnOps == 10},
		{"MaxRequestBytes", cfg.MaxRequestBytes == 2<<20},
		{"CASAttempts", cfg.CASAttempts == 9},
	} {
		if !check.ok {
			t.Errorf("the connection string did not set %s", check.field)
		}
	}

	for _, bad := range []string{
		"serializable=perhaps", "leases=sometimes", "leasebucket=soon", "leasehybrid=soon", "minleasettl=soon",
		"clockskew=soon", "dialtimeout=soon", "keepalive=soon", "keepalivetimeout=soon", "autosync=soon",
		"rejectoldcluster=perhaps", "healthtimeout=soon", "disablehealthcheck=perhaps", "probe=perhaps",
		"allowflush=perhaps", "batchreads=sometimes", "batchconcurrency=many", "scanbatch=many", "maxperrequest=many", "casattempts=many", "maxtxnops=many",
		"maxrequestbytes=lots",
	} {
		u, err := dsn.Parse("etcd://localhost:2379?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v, want ErrInvalidArgument", bad, err)
		}
	}
}

// The credentials these tests hand over as the values that must appear in no
// rendering, no error, no log and no probe report.
const (
	testPassword = "correct-horse-battery-staple"
	testUsername = "driver-report-user"
)

// awkwardPassword is a password with an at sign in it.
//
// It is here because an endpoint is written as a URL and a redaction has to
// decide where the userinfo ends. Cutting at the first at sign of the rest of
// the string leaves everything between it and the real separator in the host,
// which is the tail of the password, so the shape below is what tells a
// redaction that works from one that only looks as though it does.
//
// Its pieces are words that appear nowhere in a rendered configuration, because
// the check below searches for each piece on its own and a piece that is also a
// field name would fail against a rendering that leaked nothing.
const awkwardPassword = "zaphod@beeble@brox"

// TestConfigStringRendersNoSecret decides the rule section 6 sets and this
// tree has broken three times: a configuration a program logs at startup
// carries no credential.
//
// The endpoints are where it is hardest. The renderer decides what is a secret
// from a field's name and its type, and an endpoint list is a list of
// addresses, so a credential a caller wrote inside one is a credential in a
// field nothing thinks of as one. Each case below is a shape that has to
// survive the redaction rather than a repetition of the one above it.
func TestConfigStringRendersNoSecret(t *testing.T) {
	t.Parallel()

	for _, c := range []struct {
		name     string
		endpoint string
		secret   string
	}{
		{
			name:     "ACredentialInsideAnEndpoint",
			endpoint: "https://" + testUsername + ":" + testPassword + "@etcd.example:2379",
			secret:   testPassword,
		},
		{
			// The case the private redaction this driver used to carry got
			// wrong. It cut the userinfo at the first at sign of the rest of
			// the string, so "pa" was replaced and "ss@word" was rendered as
			// part of the host.
			name:     "ACredentialWithAnAtSignInsideAnEndpoint",
			endpoint: "https://" + testUsername + ":" + awkwardPassword + "@etcd.example:2379",
			secret:   awkwardPassword,
		},
		{
			// The same without a scheme, because the client library accepts a
			// bare authority and a redaction that needed the scheme to find
			// the authority would pass the case above and leak this one.
			name:     "ACredentialInsideASchemelessEndpoint",
			endpoint: testUsername + ":" + awkwardPassword + "@etcd.example:2379",
			secret:   awkwardPassword,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{
				Endpoints: []string{"etcd.example:2379", c.endpoint},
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
			rendered := cfg.String()
			// Every failure below reports what was rendered, under what, and
			// how long the result was, and none of them prints the result.
			// Each fires exactly when the text under suspicion carries the
			// credential, so quoting it would be quoting a credential by
			// construction, and a test log is read by more people than a
			// production log. The configuration is written out three lines
			// above, so the verb and the length are all a reader needs to
			// reproduce it.
			if strings.Contains(rendered, testPassword) {
				t.Errorf("Config.String over an endpoint carrying a credential carries the password itself; the rendering is %d bytes and is not printed here", len(rendered))
			}
			if !strings.Contains(rendered, driverutil.RedactedText) {
				t.Errorf("Config.String over an endpoint carrying a credential has no marker where the password was, so nothing was redacted; the rendering is %d bytes and is not printed here", len(rendered))
			}
			// Any part of the endpoint's own credential is a leak, and the
			// tail of one is what a redaction that cuts in the wrong place
			// leaves behind. So the whole of it is searched for and so is each
			// piece an at sign divides it into.
			for piece := range strings.SplitSeq(c.secret, "@") {
				if piece == "" {
					continue
				}
				if strings.Contains(rendered, piece) {
					t.Errorf("a piece of %d bytes of the endpoint's own credential survived Config.String, which is what a redaction that cuts in the wrong place leaves behind; the rendering is %d bytes and neither it nor the piece is printed here",
						len(piece), len(rendered))
				}
			}
		})
	}
}

// TestErrorsCarryNoCredential decides the rule for the other path a credential
// travels: an error a program logs.
func TestErrorsCarryNoCredential(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	t.Run("AnAddressCarryingOneIsRefusedBeforeItIsDialled", func(t *testing.T) {
		// The first line of defence: a credential in an address never enters
		// the configuration, so it cannot reach a log line that prints the
		// endpoint list or an error that names the address.
		_, err := Open(ctx, Config{
			Endpoints: []string{"https://" + testUsername + ":" + testPassword + "@127.0.0.1:1"},
		})
		if err == nil {
			t.Fatal("an address carrying a credential was accepted")
		}
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("Open's refusal of an address carrying a credential carries the credential it refused; the message is %d bytes and is not printed here", len(err.Error()))
		}
	})

	t.Run("ADialFailureCarriesNoPassword", func(t *testing.T) {
		// A listener that accepts and never answers, which is what makes the
		// handshake fail rather than the connection be refused at once.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()

		_, err = Open(ctx, Config{
			Endpoints:     []string{listener.Addr().String()},
			Username:      testUsername,
			Password:      testPassword,
			DialTimeout:   300 * time.Millisecond,
			HealthTimeout: 300 * time.Millisecond,
		})
		if err == nil {
			t.Fatal("opening against a server that never answers succeeded")
		}
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("Open's failure against a server that never answers carries the password; the message is %d bytes and is not printed here", len(err.Error()))
		}
	})

	t.Run("ABorrowedClientsAddressIsScrubbedToo", func(t *testing.T) {
		// New borrows the endpoints with the client, so the refusal above never
		// runs. The scrub is what covers that path, and this is the store whose
		// configuration carries the credential the cluster would quote back.
		cfg := Config{Endpoints: []string{"https://u:" + testPassword + "@etcd.example:2379"}}
		scrubbed := cfg.scrub(errorText("dial etcd.example:2379: rejected credential " + testPassword))
		if strings.Contains(scrubbed.Error(), testPassword) {
			t.Errorf("Config.scrub over a borrowed client's error left the credential in; the scrubbed message is %d bytes and is not printed here", len(scrubbed.Error()))
		}
	})
}

// FuzzConfigRendersNoSecret drives the renderer over configurations a test
// author would not write.
//
// It is the target section 31 asks of a driver's configuration, and it asks
// of the whole of the rendering rather than of the field the password was put
// in, because the leaks this tree has had were all somewhere else. The question
// is asked by rendering the same configuration with each of two other
// passwords of the same length and requiring the three renderings to be
// equal. The two are its stand-in, which flips the lowest bit of every byte of
// it, and a run of x's, which owes it nothing but the length. The comparison
// replaced a search for the password's text, which needed two guards against
// coincidences the fuzzer found and still reported a leak for any password
// that is a run of the rendering's own words: "ServerNa" is in every
// rendering, because every rendering names ServerName.
//
// The comparison fails when the rendering differs from either of theirs, and
// only then, so whatever a rendering shows alike for all three passes: the
// length, which the rendering prints on purpose as the client key's
// "<N bytes>", and anything else the three have in common, such as being
// ASCII, for a password that is. The run of x's is there because the stand-in
// alone passed a rendering that showed a password and its stand-in alike: a
// renderer that appended whichever of the two sorted first put "hunter2" whole
// in the rendering and passed. With the run of x's it fails on "hunter2". What
// keeps the length out of the password's own field is the check that the
// field reads exactly the marker.
func FuzzConfigRendersNoSecret(f *testing.F) {
	f.Add("hunter2", "user", "etcd.example:2379", "/app/", true)
	f.Add("", "", "", "", false)
	f.Add("a", "a", "a", "a", true)
	f.Add(testPassword, testUsername, "https://u:"+testPassword+"@etcd.example:2379", "/", true)
	f.Add("ServerNa", "", "", "", false)
	f.Add("d *", "", "", "", false)
	// A user name carrying the marker, which a search for the marker would
	// take for the password's field.
	f.Add("hunter2", "Password: ***, ", "", "", false)

	f.Fuzz(func(t *testing.T, password, username, endpoint, prefix string, secured bool) {
		build := func(password string) Config {
			return Config{
				Endpoints: []string{endpoint},
				Username:  username,
				Password:  password,
				Prefix:    prefix,
				TLS:       driverutil.TLS{Enabled: secured, ClientKeyPEM: []byte(password)},
			}
		}
		rendered := build(password).String()
		for _, other := range otherPasswords(password) {
			if withOther := build(other.text).String(); rendered != withOther {
				t.Fatalf("Config.String depends on the %d-byte password the fuzzer chose: the renderings with it and with the %s in its place, of %d and %d bytes, first differ at byte %d, are not printed here, and the input above reproduces them",
					len(password), other.name, len(rendered), len(withOther), firstDifference(rendered, withOther))
			}
		}
		// Whatever else the rendering does, the password's own field is
		// exactly the marker, at every length: a mask of one star a byte
		// would pass the comparison above and says how long the password
		// is. It is counted against the rendering with no password, so that
		// a user name, an endpoint or a prefix that happens to contain the
		// marker does not stand in for the field.
		marker := "Password: " + driverutil.RedactedText + ", "
		if password != "" && strings.Count(rendered, marker) != strings.Count(build("").String(), marker)+1 {
			t.Fatalf("Config.String does not show the password's own field as exactly the marker; the rendering is %d bytes and is not printed here", len(rendered))
		}

		// And the scrub removes it, whole and as a truncated run, from what the
		// cluster hands back. The password is quoted between a byte it does not
		// contain, so that the scrubbed text is exactly the separator, the
		// marker and the separator again when the scrub did its work. A search
		// of the scrubbed text for the password could not say that: the
		// password "d *" is in "password ***", because the "d" is the last
		// letter of the word before the marker.
		if password == "" {
			return
		}
		sep, ok := separatorFor(password)
		if !ok {
			return
		}
		scrubbing := Config{Password: password}
		quoted := []string{password}
		if n := len(password) - 1; n >= shortestCredentialRun {
			quoted = append(quoted, password[:n])
		}
		for _, q := range quoted {
			got, want := scrubbing.scrub(errorText(sep+q+sep)).Error(), sep+redactedText+sep
			if got != want {
				t.Fatalf("Config.scrub left %d bytes where the separators and the marker are %d, from %d bytes of a %d-byte password; neither is printed here",
					len(got), len(want), len(q), len(password))
			}
		}
	})
}

// otherPassword is a password the rendering property compares one with, named
// for a failure message.
type otherPassword struct{ name, text string }

// otherPasswords returns the two passwords the rendering property compares s
// with, each as long as s: its stand-in, differentText's, and a run of x's,
// which owes s nothing but the length.
func otherPasswords(s string) []otherPassword {
	return []otherPassword{
		{"stand-in", differentText(s)},
		{"run of x's", strings.Repeat("x", len(s))},
	}
}

// differentText returns text of the same length as s that differs from it at
// every position, which is the stand-in the rendering property compares
// against. It flips the lowest bit of every byte and no other, so it can share
// bytes with s, only never in the same place: "bc" becomes "cb".
func differentText(s string) string {
	b := []byte(s)
	for i := range b {
		b[i] ^= 1
	}
	return string(b)
}

// separatorFor returns a one-byte string that s does not contain and that is
// not part of the redaction marker, or reports that every byte is taken.
func separatorFor(s string) (string, bool) {
	for b := range 256 {
		c := byte(b)
		if c != '*' && strings.IndexByte(s, c) < 0 {
			return string(c), true
		}
	}
	return "", false
}

// TestScrubRemovesATruncatedCredential decides the case the scrub exists for: a
// backend that quotes back part of what it did not understand.
func TestScrubRemovesATruncatedCredential(t *testing.T) {
	t.Parallel()
	cfg := Config{Password: testPassword}

	full := cfg.scrub(errorText("the server did not understand: " + testPassword))
	if strings.Contains(full.Error(), testPassword) {
		t.Errorf("Config.scrub left the whole credential in an error quoting it back; the scrubbed message is %d bytes and is not printed here", len(full.Error()))
	}
	truncated := cfg.scrub(errorText("the server did not understand: " + testPassword[:12]))
	if strings.Contains(truncated.Error(), testPassword[:12]) {
		t.Errorf("Config.scrub left the first twelve bytes of the credential in an error quoting them back; the scrubbed message is %d bytes and is not printed here", len(truncated.Error()))
	}
	// An error carrying nothing is returned unchanged, so that errors.As still
	// reaches the client library's own type for every error but the one that
	// was about to leak.
	clean := errorText("connection refused")
	if scrubbed := cfg.scrub(clean); !errors.Is(scrubbed, clean) {
		t.Error("an error carrying no credential was replaced rather than returned unchanged")
	}
}

// TestProbeReportCarriesNoCredential decides that the report an operator reads
// carries none either.
//
// The store here is opened with a username and a password, which is what makes
// the check able to fail: a store configured without one has no credential for
// any field to carry, and a report that named the password outright would have
// gone through unnoticed. The embedded cluster has no authentication enabled
// and the client library treats that as nothing to authenticate against, so the
// credential is in the configuration and travels with every call this store
// makes without changing what the cluster does.
//
// The surfaces are every text the driver hands back about itself: the report's
// own fields and the names of what answered and what refused, the descriptor a
// caller prints, and the configuration a program logs at startup.
func TestProbeReportCarriesNoCredential(t *testing.T) {
	t.Parallel()
	h := newHarness()
	cfg := h.config()
	cfg.Username = testUsername
	cfg.Password = testPassword

	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening a store whose configuration carries a credential: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	report := store.ProbeReport()
	if !report.Ran {
		t.Fatal("the probe did not run over a client this driver built")
	}
	if len(report.Answered) == 0 {
		t.Error("the probe answered nothing, so the descriptor's probed flag would be false")
	}
	if len(report.Fields) == 0 {
		t.Error("the probe wrote no fields, so there is nothing here for a credential to be absent from")
	}

	// A field's name is printed where the value is what carries the
	// credential, and withheld where the name itself is: the two conditions
	// are separate for that reason rather than for tidiness, because a name
	// that carries a credential cannot be quoted in the failure that says so.
	for name, value := range report.Fields {
		if strings.Contains(value, testPassword) {
			t.Errorf("the probe field %q carries a credential in its value, which is %d bytes and is not printed here", name, len(value))
		}
		if strings.Contains(name, testPassword) {
			t.Errorf("a probe field's own name carries a credential; the name is %d bytes and is not printed here", len(name))
		}
	}
	for i, name := range report.Answered {
		if strings.Contains(name, testPassword) {
			t.Errorf("the name of answered diagnostic %d carries a credential; the name is %d bytes and is not printed here", i, len(name))
		}
	}
	for i, name := range report.Denied {
		if strings.Contains(name, testPassword) {
			t.Errorf("the name of refused diagnostic %d carries a credential; the name is %d bytes and is not printed here", i, len(name))
		}
	}
	for i, reason := range report.Errors {
		if strings.Contains(reason.Error(), testPassword) {
			t.Errorf("probe failure %d carries a credential; the message is %d bytes and is not printed here", i, len(reason.Error()))
		}
	}

	descriptor := iqkvs.Inspect(store)
	for what, text := range map[string]string{
		"the descriptor's rendering":   descriptor.String(),
		"the implementation string":    descriptor.Implementation,
		"the configuration's own text": store.cfg.String(),
	} {
		if strings.Contains(text, testPassword) {
			t.Errorf("%s carries the password; it is %d bytes and is not printed here", what, len(text))
		}
	}
	for i, note := range descriptor.Notes {
		if strings.Contains(note, testPassword) {
			t.Errorf("descriptor note %d carries the password", i)
		}
	}
}

// TestARunningStoresFailuresCarryNoCredential drives the other surface an
// operator reads, which is the error a failed call returns.
//
// Every refusal here is one the driver decides rather than one the cluster
// reports, because those are the ones whose text this driver wrote, and each is
// taken over a store whose configuration holds a credential. The cluster's own
// errors travel through the scrub, which TestErrorsCarryNoCredential decides.
func TestARunningStoresFailuresCarryNoCredential(t *testing.T) {
	t.Parallel()
	h := newHarness()
	cfg := h.config()
	cfg.Username = testUsername
	cfg.Password = testPassword

	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	ctx := t.Context()

	oversized := make([]byte, store.Descriptor().Limits.MaxValueBytes+1)
	tooMany := make([]iqkvs.SetItem, store.Descriptor().Limits.MaxBatchOps+1)
	for i := range tooMany {
		tooMany[i] = iqkvs.SetItem{Key: strconv.Itoa(i), Value: []byte("v")}
	}

	failures := map[string]func() error{
		"an empty key":          func() error { return store.Set(ctx, "", []byte("v")) },
		"an oversized value":    func() error { return store.Set(ctx, "k", oversized) },
		"an over-large batch":   func() error { return store.AtomicSetMany(ctx, tooMany) },
		"a counter that is not": func() error { _, err := store.Increment(ctx, "text", 1, 0); return err },
		"a cursor from nowhere": func() error {
			for _, err := range store.Scan(ctx, iqkvs.ScanOptions{Cursor: "not-a-cursor", Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"a prefix that is empty": func() error { return store.DeletePrefix(ctx, "") },
	}
	if err := store.Set(ctx, "text", []byte("not a number")); err != nil {
		t.Fatal(err)
	}

	// And one failure the cluster decides rather than this driver, on the one
	// path whose errors are wrapped by a function of their own. A lease call's
	// failure never travels through [Store.wrap], so every row above could
	// hold and a credential could still reach a log through
	// [wrapLeaseError]; what that function does with this configuration's
	// password is decided by TestLeaseGrantFailureIsClassified, and what this
	// row decides is that the driver's own wrapping of it adds nothing.
	leasing, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening the store whose lease call is to fail: %v", err)
	}
	t.Cleanup(func() { _ = leasing.Close() })
	leasing.leases.choose = askForALeaseTheClusterWillRefuse
	failures["a lease the cluster will not grant"] = func() error {
		return leasing.SetTTL(ctx, "leased", []byte("v"), time.Second)
	}

	for what, run := range failures {
		err := run()
		if err == nil {
			t.Errorf("%s was accepted, so its error carries nothing because there is none", what)
			continue
		}
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("the error for %s carries the password; the message is %d bytes and is not printed here", what, len(err.Error()))
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	// And the refusal every call gives once the store is closed, which is the
	// one an operator sees during a shutdown race.
	switch err := store.Ping(ctx); {
	case err != nil:
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("a closed store's refusal carries the password; the message is %d bytes and is not printed here", len(err.Error()))
		}
	default:
		t.Error("a closed store answered a ping")
	}
}

// errorText is an error whose text is exactly what a test wants to scrub.
type errorTextType string

// Error returns the text.
func (e errorTextType) Error() string { return string(e) }

// errorText builds one.
func errorText(s string) error { return errorTextType(s) }

// TestTheEscapeHatchStillPrintsItsCredential holds a leak this repository
// cannot close to still being a leak.
//
// [Store.Client], [Store.Unwrap] and [Store.NativeClient] all hand back
// go.etcd.io/etcd/client/v3's own *clientv3.Client, and that value carries the
// credential twice over. It keeps the user name and the password in exported
// fields called Username and Password, and it keeps the whole clientv3.Config
// it was built from, credential included, by value in an unexported field.
// Package fmt prints an unexported field's contents as readily as an exported
// one, so both are written in full under every verb and through either log/slog
// handler. Nothing here can prevent either: a Format method answers only for a
// type its own package declares, and this type is somebody else's. So the
// driver documents it, in doc.go, on all three methods and in the mapping
// document.
//
// A document about a leak is worth exactly what the leak is worth being real.
// The day go.etcd.io stops keeping the credential where a printer reaches it,
// three paragraphs of this driver's documentation become a warning that
// frightens a reader away from a hatch that is safe, and nothing would say so.
// This is what says so.
//
// Both sources are held, and that is the point of the second half. A library
// that unexported the two fields and went on keeping the configuration by value
// would have changed the mechanism and fixed nothing, and a test watching only
// the fields would have reported a repair that had not happened.
//
// The node it opens against has no authentication enabled, and that is not a
// weakness of the check: the client library copies both halves of the
// credential out of the configuration whenever both are set, and does it in its
// constructor, before it has spoken to anything. What a server would decide is
// whether the credential is used, not whether it is kept.
func TestTheEscapeHatchStillPrintsItsCredential(t *testing.T) {
	t.Parallel()

	// The fields first, because the fields are what the documentation names. A
	// library that renamed, unexported or retyped either of them has changed
	// the mechanism whatever a particular rendering happens to contain.
	clientType := reflect.TypeFor[clientv3.Client]()
	for _, name := range []string{"Username", "Password"} {
		field, ok := clientType.FieldByName(name)
		switch {
		case !ok:
			t.Errorf("%s has no %s field any more, so the first half of the credential warning on this driver's escape hatch is out of date", clientType, name)
		case !field.IsExported():
			t.Errorf("%s.%s is no longer exported, so the first half of the credential warning on this driver's escape hatch needs re-reading", clientType, name)
		case field.Type.Kind() != reflect.String:
			t.Errorf("%s.%s is now a %s rather than a string, so what a printer writes has changed and the credential warning needs re-reading", clientType, name, field.Type.Kind())
		}
	}

	// And then the configuration the client keeps by value, which is the half
	// that survives the fields being taken away. It is unexported, and an
	// unexported field is exactly as printable as any other: package fmt
	// declines to call a method on what it finds there and writes the contents
	// regardless.
	configField, ok := fieldOfType(clientType, reflect.TypeFor[clientv3.Config]())
	if !ok {
		t.Errorf("%s no longer keeps a clientv3.Config by value, so the second half of the credential warning on this driver's escape hatch is out of date", clientType)
	}

	h := newHarness()
	cfg := h.config()
	cfg.Username = testUsername
	cfg.Password = testPassword
	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening a store whose configuration carries a credential: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// All three spellings of the hatch hand back the same client, so all three
	// carry whatever it carries. The check would be about one method otherwise.
	client := store.Client()
	if client == nil {
		t.Fatal("the escape hatch returned no client")
	}
	if store.Unwrap() != client {
		t.Error("Unwrap returned a different client from Client, so one of them is not the store's own")
	}
	if native, ok := store.NativeClient().(*clientv3.Client); !ok || native != client {
		t.Error("NativeClient returned something other than the client the other two spellings return")
	}

	// A field that exists and is never filled in leaks nothing, so what each
	// source holds is checked and not only that the source is there.
	if client.Username != testUsername {
		t.Error("the client no longer keeps the configured user name in its exported field")
	}
	if client.Password != testPassword {
		t.Error("the client no longer keeps the configured password in its exported field")
	}
	if ok {
		// Read rather than taken as an interface, because package reflect
		// refuses to hand out an unexported field as a value a program could
		// use and will still say what a string one says. That asymmetry is the
		// leak in miniature: what cannot be used can still be printed.
		//
		// Through the pointer, because dereferencing it copies the client, and
		// from go.etcd.io/etcd/client/v3 3.7 the client holds an atomic value
		// that go vet refuses to see copied.
		kept := reflect.ValueOf(client).Elem().FieldByIndex(configField.Index)
		if kept.FieldByName("Password").String() != testPassword {
			t.Error("the configuration the client keeps by value no longer carries the password")
		}
	}

	// And the leak itself, under the verbs somebody reaches for first. The
	// password is a constant of this test file and appears nowhere a real
	// deployment can see, so naming the verb that carried it costs nothing; the
	// rendering is not quoted, because it is the thing carrying it.
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		if !strings.Contains(fmt.Sprintf(verb, client), testPassword) {
			t.Errorf("the client no longer prints the password under %s, which is good news and means the warning on this driver's escape hatch is out of date", verb)
		}
	}

	// The store itself is what a caller logs instead, and it still renders
	// redacted under the same verbs. Without this the test would say what is
	// dangerous and nothing would say what is safe.
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		if strings.Contains(fmt.Sprintf(verb, store), testPassword) {
			t.Errorf("the store itself printed the password under %s, which is this driver's own defect rather than the library's", verb)
		}
	}
}

// fieldOfType returns the first field of a struct type whose type is the one
// asked for, exported or not.
//
// It is looked up by type rather than by name because the name is the library's
// private business and may change without the leak changing, while the type is
// what the warning is about.
func fieldOfType(in, wanted reflect.Type) (reflect.StructField, bool) {
	for field := range in.Fields() {
		if field.Type == wanted {
			return field, true
		}
	}
	return reflect.StructField{}, false
}

// TestTransportSecurityRefusesAnUntrustedCertificate decides the clause that a
// store opened without InsecureSkipVerify refuses a certificate it cannot
// verify.
//
// It needs a server speaking TLS rather than a container, and an embedded
// member takes one: the certificate below is generated in this process, written
// to the member's own directory and handed to it, so the three stores opened
// against it differ only in what they are told to trust. That is the whole of
// the clause, and it was reported as owed to a backend this run does not have.
//
// The refusal is what an operator sees rather than what the handshake says. The
// client library does not surface a handshake failure: it retries the
// connection until the bounded check Open is allowed runs out, so a bad trust
// chain arrives as a deadline rather than as a certificate error. The
// assertions below are that the store does not open and that nothing about the
// certificate reaches the caller as a working connection, and the text is
// logged rather than asserted on, because it is the client library's and would
// pin this test to a version of it.
func TestTransportSecurityRefusesAnUntrustedCertificate(t *testing.T) {
	member, authority := startTLSMember(t)

	base := func() Config {
		return Config{
			Endpoints:     []string{member},
			Prefix:        uniquePrefix(),
			DialTimeout:   3 * time.Second,
			HealthTimeout: 3 * time.Second,
		}
	}

	t.Run("VerificationOnRefusesIt", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true}
		store, err := Open(t.Context(), cfg)
		if err == nil {
			_ = store.Close()
			t.Fatal("a store with verification on opened against a certificate no authority on this machine signed")
		}
		t.Logf("the refusal an operator sees: %v", err)
	})

	t.Run("TheNamedAuthorityIsTrusted", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true, RootCAPEM: authority}
		store, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store told which authority signed the certificate did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the verified connection: %v", err)
		}
	})

	t.Run("TheInsecureModeIsTheOnlyOptOut", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true, InsecureSkipVerify: true}
		store, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store that skips verification did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the unverified connection: %v", err)
		}
	})

	t.Run("PlaintextAgainstATLSMemberFails", func(t *testing.T) {
		// The other half of the same fact: the scheme decides whether the
		// connection is secured at all, and a store that did not ask for
		// transport security does not silently get it.
		store, err := Open(t.Context(), base())
		if err == nil {
			_ = store.Close()
			t.Fatal("a plaintext store opened against a member that speaks only TLS")
		}
		t.Logf("the refusal a plaintext store sees: %v", err)
	})
}

// startTLSMember starts an embedded member serving its client port over TLS and
// returns its address and the authority that signed its certificate.
//
// The certificate is its own authority, which is what a self-signed certificate
// is, so a store told to trust it verifies and one told nothing does not. That
// is the pair the clause is about.
func startTLSMember(tb testing.TB) (endpoint string, authority []byte) {
	tb.Helper()

	dir := tb.TempDir()
	certPEM, keyPEM := selfSignedCertificate(tb)
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		tb.Fatalf("writing the certificate: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		tb.Fatalf("writing the key: %v", err)
	}

	ports := freePorts(2)
	client := fmt.Sprintf("https://127.0.0.1:%d", ports[0])
	peer := fmt.Sprintf("http://127.0.0.1:%d", ports[1])

	cfg := embed.NewConfig()
	cfg.Name = fmt.Sprintf("tls-%d", prefixCounter.Add(1))
	cfg.Dir = filepath.Join(dir, "data")
	cfg.ListenClientUrls = mustURLs(client)
	cfg.AdvertiseClientUrls = mustURLs(client)
	cfg.ListenPeerUrls = mustURLs(peer)
	cfg.AdvertisePeerUrls = mustURLs(peer)
	cfg.InitialCluster = cfg.Name + "=" + peer
	cfg.InitialClusterToken = "iqkvs-test-tls"
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{os.DevNull}
	// Without syncing to disk, for the reason startMemberWith gives.
	cfg.UnsafeNoFsync = true
	cfg.ClientTLSInfo.CertFile = certFile
	cfg.ClientTLSInfo.KeyFile = keyFile

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		tb.Skipf("an embedded member serving TLS would not start: %v", err)
	}
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(readyWait):
		etcd.Close()
		tb.Skip("the member serving TLS did not become ready")
	}
	tb.Cleanup(etcd.Close)

	return client, certPEM
}

// selfSignedCertificate builds a certificate for the loopback address, valid
// for an hour, which is longer than any test run and short enough that a copy
// left behind is worth nothing.
func selfSignedCertificate(tb testing.TB) (certPEM, keyPEM []byte) {
	tb.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs etcd test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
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

// TestStoreOverTLSDescribesItself decides that a store which secured its
// connection says so where a person reads it, which is the descriptor's
// implementation string rather than a note.
func TestStoreOverTLSDescribesItself(t *testing.T) {
	member, authority := startTLSMember(t)

	store, err := Open(t.Context(), Config{
		Endpoints:     []string{member},
		Prefix:        uniquePrefix(),
		DialTimeout:   3 * time.Second,
		HealthTimeout: 3 * time.Second,
		TLS:           driverutil.TLS{Enabled: true, RootCAPEM: authority},
	})
	if err != nil {
		t.Fatalf("opening over TLS: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	if got := iqkvs.Inspect(store).Implementation; !strings.Contains(got, "transport security on") {
		t.Errorf("a store over TLS describes itself as %q", got)
	}
}
