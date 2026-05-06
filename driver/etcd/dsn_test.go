package etcd

import (
	"errors"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestConnectionStrings decides that every parameter the grammar names reaches
// the field it is documented to set, and that the two schemes mean what they
// say.
func TestConnectionStrings(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		url   string
		check func(*testing.T, Config)
	}{
		"one endpoint": {
			url: "etcd://localhost:2379",
			check: func(t *testing.T, c Config) {
				if !slices.Equal(c.Endpoints, []string{"localhost:2379"}) {
					t.Errorf("endpoints are %v", c.Endpoints)
				}
				if c.TLS.Enabled {
					t.Error("the plaintext scheme turned transport security on")
				}
			},
		},
		"several endpoints and a prefix": {
			url: "etcd://a:2379,b:2379,c:2379/myapp",
			check: func(t *testing.T, c Config) {
				if len(c.Endpoints) != 3 {
					t.Errorf("endpoints are %v", c.Endpoints)
				}
				if c.Prefix != "/myapp" {
					t.Errorf("the prefix is %q", c.Prefix)
				}
			},
		},
		"transport security from the scheme": {
			url: "etcds://etcd.example:2379",
			check: func(t *testing.T, c Config) {
				if !c.TLS.Enabled {
					t.Error("the etcds scheme did not turn transport security on")
				}
			},
		},
		"a user and a password": {
			url: "etcd://someone:" + testPassword + "@etcd.example:2379",
			check: func(t *testing.T, c Config) {
				if c.Username != "someone" || c.Password != testPassword {
					t.Errorf("the credentials did not reach their fields")
				}
			},
		},
		"the lease strategy": {
			url: "etcd://localhost:2379?leases=bucketed&leasebucket=30s",
			check: func(t *testing.T, c Config) {
				if c.Leases != LeaseBucketed || c.LeaseBucket != 30*time.Second {
					t.Errorf("the lease configuration is %v/%v", c.Leases, c.LeaseBucket)
				}
			},
		},
		"the batch read form": {
			url: "etcd://localhost:2379?batchreads=concurrent&batchconcurrency=4",
			check: func(t *testing.T, c Config) {
				if c.BatchReads != BatchReadConcurrent || c.BatchConcurrency != 4 {
					t.Errorf("the batch configuration is %v/%d", c.BatchReads, c.BatchConcurrency)
				}
			},
		},
		"the server limits": {
			url: "etcd://localhost:2379?maxtxnops=256&maxrequestbytes=2MiB",
			check: func(t *testing.T, c Config) {
				if c.MaxTxnOps != 256 || c.MaxRequestBytes != 2*1024*1024 {
					t.Errorf("the limits are %d/%d", c.MaxTxnOps, c.MaxRequestBytes)
				}
			},
		},
		"serialisable reads and the probe": {
			url: "etcd://localhost:2379?serializable=true&probe=false",
			check: func(t *testing.T, c Config) {
				if !c.Serializable {
					t.Error("serialisable reads were not turned on")
				}
				if c.ProbeServer == nil || *c.ProbeServer {
					t.Error("the probe was not turned off")
				}
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			u, err := dsn.Parse(tc.url)
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("building a configuration: %v", err)
			}
			tc.check(t, cfg)
		})
	}
}

// TestAnUnknownParameterIsRefusedByName decides section 26's rule, which the
// generated parser is what makes possible: every field is asked for, so
// whatever is left is genuinely unrecognised.
func TestAnUnknownParameterIsRefusedByName(t *testing.T) {
	t.Parallel()

	u, err := dsn.Parse("etcd://localhost:2379?leasess=bucketed")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	// The generated parser asks for every field this driver has, so whatever is
	// left unread afterwards is genuinely unrecognised and can be named.
	_, err = ConfigFromDSN(u)
	if err == nil {
		t.Fatal("a misspelled parameter was accepted")
	}
	if !strings.Contains(err.Error(), "leasess") {
		t.Errorf("the refusal does not name the parameter: %v", err)
	}
	if !strings.Contains(err.Error(), "leases") {
		t.Errorf("the refusal does not suggest the parameter that was meant: %v", err)
	}
}

// TestAnUnknownSchemeIsRefused decides that this driver answers to two schemes
// and says which.
func TestAnUnknownSchemeIsRefused(t *testing.T) {
	t.Parallel()

	u, err := dsn.Parse("redis://localhost:6379")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	if _, err := ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a scheme this driver does not answer to returned %v", err)
	}
}

// TestTheGrammarNamesEveryParameter decides that the generated grammar and the
// generated parser describe the same thing, which is what stops a parameter
// from being documented and unread or read and undocumented.
func TestTheGrammarNamesEveryParameter(t *testing.T) {
	t.Parallel()

	grammar := DSNGrammar()
	if !slices.Equal(grammar.Schemes, []string{Scheme, SchemeTLS}) {
		t.Errorf("the grammar names the schemes %v", grammar.Schemes)
	}
	if len(grammar.Params) == 0 {
		t.Fatal("the grammar names no parameters")
	}
	for _, p := range grammar.Params {
		if p.Doc == "" {
			t.Errorf("the parameter %q has no documentation, so the grammar tells a reader nothing about it", p.Name)
		}
		if strings.ToLower(p.Name) != p.Name {
			t.Errorf("the parameter %q is not lower case", p.Name)
		}
	}
}

// TestRegisterAddsBothSchemes decides that the registry reaches this driver by
// both of its names and refuses to register twice.
func TestRegisterAddsBothSchemes(t *testing.T) {
	t.Parallel()

	registry := dsn.NewRegistry()
	if err := Register(registry); err != nil {
		t.Fatalf("registering: %v", err)
	}
	for _, scheme := range []string{Scheme, SchemeTLS} {
		if !slices.Contains(registry.Schemes(), scheme) {
			t.Errorf("the registry does not know %q", scheme)
		}
	}
	if err := Register(registry); err == nil {
		t.Error("registering twice was accepted")
	}
}

// TestOpenDSNReachesARunningCluster decides the whole path end to end, which is
// the only way to know the parser, the configuration and the constructor agree.
func TestOpenDSNReachesARunningCluster(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	address := strings.TrimPrefix(shared.Endpoint(), "http://")
	u, err := dsn.Parse("etcd://" + address + uniquePrefix() + "?maxtxnops=128")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	store, err := OpenDSN(ctx, u)
	if err != nil {
		t.Fatalf("opening from a connection string: %v", err)
	}
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if value, found, err := store.Get(ctx, "k"); err != nil || !found || string(value) != "v" {
		t.Errorf("reading back: %q found=%v err=%v", value, found, err)
	}
}

// FuzzEtcd_DSN drives this driver's own connection-string grammar, which is
// generated code with a parameter for every field of the Config.
//
// It is the target section 31 calls FuzzDSN, and it is about this grammar
// rather than the shared parser: ApplyDSN in zz_dsn.go is generated from the
// struct tags, nothing hand-written reads it, and the table in
// TestConnectionStrings covers the parameters somebody thought of. The property
// is the one that matters for a string an operator pastes into a deployment:
// whatever the password is, the parse either succeeds or fails the same way and
// the text that comes back is the same text, so nothing a caller reads is a
// function of the credential.
func FuzzEtcd_DSN(f *testing.F) {
	f.Add("etcd", "localhost:2379", "someone", "app", "leases=bucketed&leasebucket=30s")
	f.Add("etcds", "a:2379,b:2379,c:2379", "", "", "serializable=1&probe=false")
	f.Add("etcd", "[::1]:2379", "u", "a/b", "maxrequestbytes=2MB&maxtxnops=64")
	f.Add("etcd", "", "", "", "leases=nonesuch")
	f.Add("etcd", "localhost", "u", "", "dialtimeout=notaduration")
	f.Add("etcd", "localhost:2379", "u", "", "unknownparameter=1")
	f.Add("etcd", "localhost:2379", "u", "", "minleasettl=2s&clockskew=1s&allowflush=yes")
	f.Add("nothing", "localhost:2379", "", "", "")

	f.Fuzz(func(t *testing.T, scheme, host, user, path, query string) {
		const marker = "P4ssw0rd-that-must-not-appear"
		other := strings.Repeat("Z", len(marker))
		if strings.Contains(scheme+host+user+path+query, marker) ||
			strings.Contains(scheme+host+user+path+query, other) {
			// The property below is about the password and not about an input
			// that happens to carry the same text.
			return
		}

		render := func(password string) (string, bool) {
			raw := scheme + "://"
			if user != "" || password != "" {
				raw += url.UserPassword(user, password).String() + "@"
			}
			raw += host
			if path != "" {
				raw += "/" + path
			}
			if query != "" {
				raw += "?" + query
			}

			u, err := dsn.Parse(raw)
			if err != nil {
				return "parse: " + err.Error(), false
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				return "config: " + err.Error() + " " + u.String(), false
			}
			// Validate is the other text a caller reads off a connection
			// string, and it names fields the parser filled in.
			text := cfg.String() + " " + u.String()
			if err := cfg.Validate(); err != nil {
				text += " validate: " + err.Error()
			}
			return text, true
		}

		withMarker, ok := render(marker)
		withOther, otherOK := render(other)
		if ok != otherOK {
			t.Fatalf("the password decided whether the connection string parsed: %v against %v", ok, otherOK)
		}
		// None of the three prints a rendering. Each fires exactly when the
		// text it is about is a function of the password or contains it, so
		// printing it would put a credential in a test log, which is read by
		// more people than a production log. What is printed instead is where
		// the two renderings first differ and how long each is, which is what
		// a reader needs to reproduce it from the seed the fuzzer reports.
		if withMarker != withOther {
			t.Fatalf("the rendering depends on the password: two renderings of %d and %d bytes differ from byte %d, and neither is printed here",
				len(withMarker), len(withOther), firstDifference(withMarker, withOther))
		}
		if strings.Contains(withMarker, marker) {
			t.Fatalf("the password reached text a caller reads; that text is %d bytes and is not printed here", len(withMarker))
		}
		if ok && !strings.Contains(withMarker, driverutil.RedactedText) {
			t.Fatalf("a password was set and nothing was redacted; the text a caller reads is %d bytes and is not printed here", len(withMarker))
		}
	})
}

// firstDifference returns the index of the first byte at which two strings
// differ, or their common length when one is a prefix of the other.
//
// It is what a failure about two renderings can say instead of the renderings,
// when the failure fires precisely because one of them may carry a credential.
func firstDifference(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}
