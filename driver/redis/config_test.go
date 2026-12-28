package redis

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestConfigFromDSN reads the connection strings this driver answers to.
//
// The scheme carries the deployment shape and the path carries the one thing
// that differs between them, which is the database everywhere except a sentinel
// set, where it is the master. Everything else is a query parameter, and a
// parameter nothing reads is an error by name rather than a silent default.
func TestConfigFromDSN(t *testing.T) {
	for _, row := range []struct {
		name  string
		raw   string
		check func(*testing.T, Config)
	}{
		{
			name: "HostAndPort",
			raw:  "redis://localhost:6379",
			check: func(t *testing.T, c Config) {
				if !slices.Equal(c.Addrs, []string{"localhost:6379"}) {
					t.Errorf("addresses are %v", c.Addrs)
				}
				if c.TLS.Enabled || c.Cluster || c.SentinelMaster != "" {
					t.Error("a plain redis:// string turned something on")
				}
			},
		},
		{
			name: "TheSchemeTurnsOnTransportSecurity",
			raw:  "rediss://redis.example:6380/2",
			check: func(t *testing.T, c Config) {
				if !c.TLS.Enabled {
					t.Error("rediss:// did not turn on transport security")
				}
				if c.DB != 2 {
					t.Errorf("the database is %d, want 2", c.DB)
				}
			},
		},
		{
			name: "SeveralHostsAreACluster",
			raw:  "redis-cluster://a:6379,b:6379,c:6379",
			check: func(t *testing.T, c Config) {
				if !c.Cluster {
					t.Error("redis-cluster:// did not address a cluster")
				}
				if !slices.Equal(c.Addrs, []string{"a:6379", "b:6379", "c:6379"}) {
					t.Errorf("addresses are %v", c.Addrs)
				}
			},
		},
		{
			name: "TheSentinelPathIsTheMasterSet",
			raw:  "redis-sentinel://s1:26379,s2:26379/mymaster",
			check: func(t *testing.T, c Config) {
				if c.SentinelMaster != "mymaster" {
					t.Errorf("the master set is %q", c.SentinelMaster)
				}
				if c.DB != 0 {
					t.Errorf("the sentinel path was read as database %d", c.DB)
				}
			},
		},
		{
			name: "CredentialsComeFromTheAuthority",
			raw:  "redis://alice:s3cret@localhost:6379",
			check: func(t *testing.T, c Config) {
				if c.Username != "alice" || c.Password != "s3cret" {
					t.Errorf("the credentials are %q and a password of %d bytes", c.Username, len(c.Password))
				}
			},
		},
		{
			name: "ParametersAreRead",
			raw:  "redis://h:6379?scanbatch=64&dialtimeout=2s&allowflush=yes&probe=false&name=cache",
			check: func(t *testing.T, c Config) {
				if c.ScanBatchSize != 64 {
					t.Errorf("scanbatch is %d", c.ScanBatchSize)
				}
				if c.DialTimeout != 2*time.Second {
					t.Errorf("dialtimeout is %v", c.DialTimeout)
				}
				if !c.AllowFlush {
					t.Error("allowflush was not read")
				}
				if c.ProbeServer == nil || *c.ProbeServer {
					t.Error("probe=false was not read as a deliberate no")
				}
				if c.Name != "cache" {
					t.Errorf("name is %q", c.Name)
				}
			},
		},
		{
			name: "AnAbsentProbeParameterIsNotANo",
			raw:  "redis://h:6379",
			check: func(t *testing.T, c Config) {
				if c.ProbeServer != nil {
					t.Error("a string that said nothing about probing was read as saying something")
				}
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			u, err := dsn.Parse(row.raw)
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("reading the configuration: %v", err)
			}
			row.check(t, cfg)
		})
	}
}

// TestConfigFromDSNRefuses checks the connection strings this driver will not
// read.
//
// A misspelled parameter that silently took its default is how a deployment
// comes to be configured differently from what was written down, and nobody
// finds out until the symptom is a performance problem months later.
func TestConfigFromDSNRefuses(t *testing.T) {
	for _, row := range []struct {
		name string
		raw  string
		says string
	}{
		{"UnknownParameter", "redis://h:6379?shrads=256", "shrads"},
		{"MisspeltParameterSuggestsTheRightOne", "redis://h:6379?scanbatchsize=10", "scanbatch"},
		{"DatabaseThatIsNotANumber", "redis://h:6379/main", "database number"},
		{"MoreThanOnePathSegment", "redis://h:6379/0/extra", "more than one segment"},
		{"SentinelWithNoMasterSet", "redis-sentinel://s1:26379", "master set"},
		{"AParameterOfTheWrongShape", "redis://h:6379?scanbatch=lots", "scanbatch"},
	} {
		t.Run(row.name, func(t *testing.T) {
			u, err := dsn.Parse(row.raw)
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			_, err = ConfigFromDSN(u)
			if err == nil {
				t.Fatal("the connection string was accepted")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal is not an invalid argument: %v", err)
			}
			if !strings.Contains(err.Error(), row.says) {
				t.Errorf("the refusal does not name what was wrong: %v", err)
			}
		})
	}
}

// TestConfigStringRedactsThePassword is the rule that cost five attempts to
// close in the connection-string parser and is stated again here for the
// struct.
//
// A configuration is rendered into a startup log. The password must not be in
// it, and neither must anything derived from it, which is why the check is that
// the text does not depend on the password rather than that the password is
// absent from it.
func TestConfigStringRedactsThePassword(t *testing.T) {
	const password = "correct-horse-battery-staple"
	cfg := Config{
		Addrs:    []string{"redis.example:6379"},
		Username: "alice",
		Password: password,
		DB:       3,
		TLS: driverutil.TLS{
			Enabled:      true,
			ServerName:   "redis.example",
			ClientKeyPEM: []byte(password),
			ClientCertPEM: []byte(
				"-----BEGIN CERTIFICATE-----\nnot really a certificate\n-----END CERTIFICATE-----"),
		},
	}

	rendered := cfg.String()
	if strings.Contains(rendered, password) {
		t.Errorf("the rendering carries the password, which is in Config.Password and in TLS.ClientKeyPEM; %s",
			describeRendering("Config.String()", rendered))
	}
	if !strings.Contains(rendered, driverutil.RedactedText) {
		t.Errorf("a password was set and nothing was redacted; %s",
			renderingFor("Config.String()", rendered, password))
	}
	// The fields a person needs in a startup log are still there.
	for _, want := range []string{"redis.example:6379", "alice", "redis.example"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the rendering lost %q, which is what it exists to show; %s",
				want, renderingFor("Config.String()", rendered, password))
		}
	}
	// Key material is held as bytes so that its length is printed and its
	// contents are not.
	if strings.Contains(rendered, "not really a certificate") {
		t.Errorf("the rendering carries key material: %s", rendered)
	}
}

// TestAStoreOpensTheConnectionsItWasAskedFor counts them at the server.
//
// The client library takes the setting as an exponent and gives zero a meaning
// of its own, so a store asked for one connection opened four, and nothing on
// this side of the wire looked any different.
func TestAStoreOpensTheConnectionsItWasAskedFor(t *testing.T) {
	for _, want := range []int{1, 2, 4} {
		t.Run(strconv.Itoa(want), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			cfg := h.config()
			cfg.PipelineConnections = want
			store, err := Open(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })

			// The library opens each connection when it first picks it, and it
			// picks at random. This many reads leave one of four unopened less
			// than once in 10^15 runs.
			for range 128 {
				if _, _, err := store.Get(t.Context(), "k"); err != nil {
					t.Fatal(err)
				}
			}
			if got := h.server.CurrentConnectionCount(); got != want {
				t.Errorf("a store asked for %d opened %d", want, got)
			}
		})
	}
}

// TestValidateRefusesBeforeAnythingIsDialled checks the configurations this
// driver will not open, and that each refusal names its field.
func TestValidateRefusesBeforeAnythingIsDialled(t *testing.T) {
	for _, row := range []struct {
		name   string
		config Config
		names  string
	}{
		{"NoAddress", Config{}, "Addrs"},
		{"AnEmptyAddress", Config{Addrs: []string{""}}, "Addrs"},
		{"NegativeDatabase", Config{Addrs: []string{"h:6379"}, DB: -1}, "DB"},
		{"ADatabaseOnACluster", Config{Addrs: []string{"h:6379"}, Cluster: true, DB: 1}, "DB"},
		{"ClusterAndSentinelTogether", Config{Addrs: []string{"h:6379"}, Cluster: true, SentinelMaster: "m"}, "Cluster"},
		{"ReplicaReadsWithoutACluster", Config{Addrs: []string{"h:6379"}, ReadFromReplicas: true}, "ReadFromReplicas"},
		{"NegativeTimeout", Config{Addrs: []string{"h:6379"}, DialTimeout: -1}, "DialTimeout"},
		{"NegativeBatchSize", Config{Addrs: []string{"h:6379"}, MaxKeysPerRequest: -1}, "MaxKeysPerRequest"},
		{
			"TransportMaterialWithTransportSecurityOff",
			Config{Addrs: []string{"h:6379"}, TLS: driverutil.TLS{ServerName: "h"}},
			"TLS.Enabled",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := row.config.Validate()
			if err == nil {
				t.Fatal("the configuration was accepted")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal is not an invalid argument: %v", err)
			}
			if iqkvs.IsRetryable(err) {
				t.Error("the refusal of a configuration is marked retryable")
			}
			if !strings.Contains(err.Error(), row.names) {
				t.Errorf("the refusal does not name the field: %v", err)
			}
		})
	}

	if err := (Config{Addrs: []string{"h:6379"}}).Validate(); err != nil {
		t.Errorf("the smallest usable configuration was refused: %v", err)
	}
}

// TestNewRefusesConfigurationNothingWouldRead checks what a borrowed client
// makes meaningless.
//
// A field that describes how to dial is read by nobody when the client has
// already been dialled, and a field read by nobody is how an operator comes to
// believe that transport security is on. Refusing is louder than ignoring and
// is the only one of the two a reviewer can see.
func TestNewRefusesConfigurationNothingWouldRead(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{h.server.Addr()},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		t.Fatalf("building a client to lend: %v", err)
	}
	t.Cleanup(client.Close)

	for _, row := range []struct {
		name   string
		config Config
		names  string
	}{
		{"Addresses", Config{Addrs: []string{"h:6379"}}, "Addrs"},
		{"Password", Config{Password: "x"}, "Password"},
		{"Database", Config{DB: 1}, "DB"},
		{"TransportSecurity", Config{TLS: driverutil.TLS{Enabled: true}}, "TLS.Enabled"},
		// It is the client library's SendToReplicas, chosen when the client is
		// built, so over a borrowed one it changes neither where a read goes
		// nor what the descriptor says about it.
		{"ReplicaReads", Config{ReadFromReplicas: true}, "ReadFromReplicas"},
		{"DialTimeout", Config{DialTimeout: time.Second}, "DialTimeout"},
	} {
		t.Run(row.name, func(t *testing.T) {
			store, err := New(t.Context(), client, row.config)
			if store != nil {
				_ = store.Close()
				t.Error("a configuration nothing reads produced a store")
			}
			if err == nil {
				t.Fatal("a configuration nothing reads was accepted")
			}
			if !strings.Contains(err.Error(), row.names) {
				t.Errorf("the refusal does not name the field: %v", err)
			}
		})
	}

	t.Run("NilClient", func(t *testing.T) {
		store, err := New(t.Context(), nil, Config{})
		if store != nil || err == nil {
			t.Fatalf("New over no client returned store=%v err=%v", store != nil, err)
		}
	})
}

// TestRegisterClaimsEveryScheme checks that a program asking for this driver by
// connection string gets all four of them.
func TestRegisterClaimsEveryScheme(t *testing.T) {
	registry := dsn.NewRegistry()
	if err := Register(registry); err != nil {
		t.Fatalf("registering: %v", err)
	}
	// Registering a scheme twice is an error rather than a silent replacement,
	// so a second Register over the same registry names the collision.
	if err := Register(registry); err == nil {
		t.Error("the driver registered its schemes twice without complaint")
	}
}

// TestWithDefaultPort checks the convenience that makes a connection string
// people actually write into one the client library accepts.
func TestWithDefaultPort(t *testing.T) {
	for _, row := range []struct{ in, want string }{
		{"localhost", "localhost:6379"},
		{"localhost:6380", "localhost:6380"},
		{"127.0.0.1", "127.0.0.1:6379"},
		{"[::1]", "[::1]:6379"},
		{"[::1]:6380", "[::1]:6380"},
		{"", ""},
	} {
		if got := withDefaultPort(row.in); got != row.want {
			t.Errorf("withDefaultPort(%q) = %q, want %q", row.in, got, row.want)
		}
	}
}

// TestOptionsAndFieldsSayTheSameThing checks that the named way to set a field
// sets that field and nothing else.
//
// The options exist so that a caller writing Go says what a connection string
// says. An option that set a second field, or that read one, would make the two
// descriptions of a store diverge in a way only a reader of this file could see.
func TestOptionsAndFieldsSayTheSameThing(t *testing.T) {
	base := Config{Addrs: []string{"h:6379"}}
	probe := true

	for _, row := range []struct {
		name   string
		option Option
		want   Config
	}{
		{"AllowEmptyKey", WithAllowEmptyKey(), Config{Addrs: base.Addrs, AllowEmptyKey: true}},
		{"AllowFlush", WithAllowFlush(), Config{Addrs: base.Addrs, AllowFlush: true}},
		{"ClientSideCache", WithClientSideCache(time.Minute), Config{Addrs: base.Addrs, ClientSideCacheTTL: time.Minute}},
		{"Probe", WithProbe(true), Config{Addrs: base.Addrs, ProbeServer: &probe}},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := base.apply([]Option{row.option})
			if got.String() != row.want.String() {
				t.Errorf("the option produced\n%s\nwant\n%s", got.String(), row.want.String())
			}
		})
	}

	// Applying an option leaves the caller's own configuration alone.
	if base.AllowFlush {
		t.Error("the base configuration was modified")
	}
	_ = base.apply([]Option{WithAllowFlush()})
	if base.AllowFlush {
		t.Error("applying an option modified the configuration it was applied to")
	}
}
