package redis

import (
	"errors"
	"fmt"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/redis/rueidis"
	"slices"
	"strings"
	"testing"
	"time"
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

// The credential every test in this file looks for.
//
// It is one value, written once, so that a test that forgot to look for it in
// one more place is a test that names the same string as the rest.
const (
	testUser     = "iqkvs-user"
	testPassword = "hunter2-correct-horse-battery-staple"
)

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

// unknownCommand is the error a server sends for a command it does not have.
//
// It quotes the arguments it did not understand, truncated, which is what makes
// it the one shape that carries a credential back to the client: the handshake
// is the single exchange where the password is an argument. Redis sends exactly
// this, and so do several protocol proxies and managed services, which is why
// this driver already has a branch for the shape.
func unknownCommand(name string, args []string, truncate int) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		if truncate > 0 && len(arg) > truncate {
			arg = arg[:truncate]
		}
		quoted = append(quoted, "'"+arg+"'")
	}
	return "ERR unknown command '" + name + "', with args beginning with: " + strings.Join(quoted, ", ") + ","
}

// quotesTheHandshake is a server that does not understand the commands the
// client library authenticates with and says so by quoting them.
func quotesTheHandshake(truncate int) func(*server.Peer, string, []string) bool {
	return func(c *server.Peer, cmd string, args []string) bool {
		switch strings.ToUpper(cmd) {
		case "HELLO", "AUTH":
			c.WriteError(unknownCommand(strings.ToUpper(cmd), args, truncate))
			return true
		}
		return false
	}
}

// TestOpenCarriesNoCredentialWhenTheServerQuotesTheHandshake is the leak this
// file exists for.
//
// The client library authenticates with HELLO and falls back to AUTH, so the
// password is an argument of the one command that can fail before anything else
// runs. A server that answers by quoting the arguments hands it to whoever logs
// the error, and Open used to put the client library's error into the returned
// one verbatim.
//
// The truncated row is the same defect one step further on: the real server
// cuts each quoted argument short, so the text can carry a prefix of the
// password rather than the whole of it, and a scrub that looked only for the
// whole would leave the prefix in the log.
func TestOpenCarriesNoCredentialWhenTheServerQuotesTheHandshake(t *testing.T) {
	for _, row := range []struct {
		name     string
		password string
		truncate int
	}{
		{name: "TheWholeCredential", password: testPassword},
		{name: "ACredentialTheServerTruncated", password: strings.Repeat(testPassword, 8), truncate: 128},
	} {
		t.Run(row.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				return quotesTheHandshake(row.truncate)(c, cmd, args)
			})

			store, err := Open(t.Context(), Config{
				Addrs:         []string{mr.Addr()},
				Username:      testUser,
				Password:      row.password,
				DialTimeout:   time.Second,
				HealthTimeout: time.Second,
			})
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatal("the store opened against a server that refused the handshake")
			}
			assertNoCredential(t, err, row.password)
			// The error still says what happened, which is what stops the scrub
			// from being a way of losing the diagnosis.
			if !strings.Contains(err.Error(), "unknown command") {
				t.Errorf("the error no longer says what the server answered: %v", err)
			}
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen {
				t.Errorf("the error is not an *OpError naming Open: %v", err)
			}
		})
	}
}

// TestAnOperationCarriesNoCredentialWhenTheServerQuotesTheHandshake covers the
// same reply reached through a call rather than through the constructor.
//
// The client library opens connections when it needs them and authenticates
// each one, so the handshake's own failure can arrive as the answer to an
// ordinary read long after Open returned. The scrub is therefore in the
// wrapping every operation shares rather than in the constructor alone.
func TestAnOperationCarriesNoCredentialWhenTheServerQuotesTheHandshake(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)

	store, err := Open(t.Context(), Config{
		Addrs:               []string{mr.Addr()},
		Username:            testUser,
		Password:            testPassword,
		DialTimeout:         time.Second,
		HealthTimeout:       time.Second,
		PipelineConnections: 1,
	})
	if err != nil {
		t.Fatalf("opening against a server that wants the password: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if strings.ToUpper(cmd) != "GET" {
			return false
		}
		// The server answers the read with the handshake's own refusal, which
		// is what a connection that re-authenticated under the call produces.
		c.WriteError(unknownCommand("AUTH", []string{testUser, testPassword}, 0))
		return true
	})

	_, _, err = store.Get(t.Context(), "k")
	if err == nil {
		t.Fatal("the read succeeded against a server that refused it")
	}
	assertNoCredential(t, err, testPassword)
}

// TestTheProbeReportCarriesNoCredential covers the third place the same reply
// can arrive.
//
// The probe's report is printed by operators, which is the whole reason it
// exists, so an error collected into it is an error about to be logged. The
// reply here is a failure rather than a refusal, because a refusal is recorded
// in the report by the name of the command and the server's text is dropped, so
// a refusal could not carry anything out; what reaches the report's errors is
// the diagnostic that failed for some other reason, and a proxy that answers a
// command it cannot forward by quoting the connection's traffic is one of them.
func TestTheProbeReportCarriesNoCredential(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)
	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if strings.ToUpper(cmd) != "CONFIG" {
			return false
		}
		c.WriteError("ERR Protocol error: cannot forward CONFIG on a connection that sent AUTH " +
			testUser + " " + testPassword)
		return true
	})

	store, err := Open(t.Context(), Config{
		Addrs:         []string{mr.Addr()},
		Username:      testUser,
		Password:      testPassword,
		DialTimeout:   time.Second,
		HealthTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	report := store.ProbeReport()
	if len(report.Errors) == 0 {
		t.Fatalf("the probe collected no error, so this test decides nothing: %+v", report)
	}
	for _, reportErr := range report.Errors {
		assertNoCredential(t, reportErr, testPassword)
	}
	if rendered := fmt.Sprint(report); strings.Contains(rendered, testPassword) {
		t.Error("printing the probe report writes the password; " +
			describeRendering("the report printed with fmt.Sprint", rendered))
	}
}

// TestAnErrorThatCarriesNoCredentialKeepsItsChain is the limit of the scrub.
//
// Replacing an error rather than wrapping it is what keeps the credential out
// of a chain somebody unwraps, and it would be a poor trade if it happened to
// every error: the error-classification contract requires that errors.As still reach the client
// library's own type. So the text is compared before anything is replaced, and
// an error that carried no credential is returned exactly as it was, which is
// every error this driver produces except the one shape above.
func TestAnErrorThatCarriesNoCredentialKeepsItsChain(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)

	store, err := Open(t.Context(), Config{
		Addrs:         []string{mr.Addr()},
		Username:      testUser,
		Password:      testPassword,
		DialTimeout:   time.Second,
		HealthTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := t.Context()
	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	_, err = store.Increment(ctx, "counter", 1, 0)
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Fatalf("incrementing a value that is not a number returned %v", err)
	}
	if !errors.As(err, new(*rueidis.RedisError)) {
		t.Errorf("the server's own error did not survive a store that has a password configured: %v", err)
	}
}

// TestScrubbedTextReplacesEveryRunItFinds is the unit the three tests above
// depend on.
//
// Each row is a shape the text can carry the credential in, and the last two
// are the reason the search is for runs rather than for the whole: a server
// truncates what it quotes, and a reply can quote it twice at two lengths.
func TestScrubbedTextReplacesEveryRunItFinds(t *testing.T) {
	secret := "0123456789abcdef"
	for _, row := range []struct {
		name    string
		text    string
		want    string
		changed bool
	}{
		{
			name: "NothingToDo",
			text: "ERR unknown command 'PING'",
			want: "ERR unknown command 'PING'",
		},
		{
			name:    "TheWholeCredential",
			text:    "args beginning with: 'u', '0123456789abcdef',",
			want:    "args beginning with: 'u', '***',",
			changed: true,
		},
		{
			name:    "APrefixTheServerTruncated",
			text:    "args beginning with: 'u', '0123456789ab',",
			want:    "args beginning with: 'u', '***',",
			changed: true,
		},
		{
			name:    "TwoQuotationsOfDifferentLengths",
			text:    "'0123456789abcdef' and later '0123456789ab'",
			want:    "'***' and later '***'",
			changed: true,
		},
		{
			name: "ARunTooShortToBeWorthMatching",
			text: "the reply began with 0123",
			want: "the reply began with 0123",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, changed := scrubText(row.text, []string{secret})
			switch {
			case got == row.want:
			case strings.Contains(got, secret):
				// The one branch that must not quote what it found. A scrubbed
				// text still carrying the credential is exactly the failure
				// this row exists to catch, so printing it would write the
				// credential into the log of the test that caught it. The row
				// name says which shape was fed in and the expectation is two
				// lines up, so a reader has everything but the leak itself.
				t.Errorf("the scrub left the credential in the text; %s",
					describeRendering("the scrubbed text", got))
			default:
				// Safe to quote: the credential is not in it, so this is an
				// ordinary disagreement about how a scrubbed text should read.
				t.Errorf("the text became %q, want %q", got, row.want)
			}
			if changed != row.changed {
				t.Errorf("the scrub reported changed=%v, want %v", changed, row.changed)
			}
		})
	}

	// A configuration with no password scrubs nothing, which is what keeps the
	// cost of this off every driver that does not authenticate.
	if err := (Config{}).scrub(errors.New("ERR something")); err == nil || err.Error() != "ERR something" {
		t.Errorf("a configuration with no password changed an error: %v", err)
	}
}

// leakedRun is the length of a piece of a credential that this file counts as a
// leak.
//
// Looking for the whole password is the check that cannot fail: a server
// truncates what it quotes, so the text carries a piece of the credential and a
// test comparing against the whole of it passes over the leak it was written to
// find. The number is written here rather than taken from the driver, so that a
// change to the driver's own floor does not quietly change what this asserts;
// it is longer than that floor, which makes this a lower bound on the rule
// rather than a restatement of it.
const leakedRun = 16

// assertNoCredential fails when any recognisable piece of the password appears
// in an error or in anything it can be unwrapped to.
//
// The whole chain rather than the outermost message, because an error that can
// be unwrapped is an error somebody prints: a handler that logs err.Error() and
// one that logs the cause it reached with errors.As are both ordinary, and the
// rule this repository makes is about the error rather than about one rendering
// of it.
func assertNoCredential(tb testing.TB, err error, password string) {
	tb.Helper()
	carries := func(text string) bool {
		if len(password) <= leakedRun {
			return strings.Contains(text, password)
		}
		for at := 0; at+leakedRun <= len(password); at++ {
			if strings.Contains(text, password[at:at+leakedRun]) {
				return true
			}
		}
		return false
	}
	var walk func(error, int)
	walk = func(err error, depth int) {
		if err == nil || depth > 16 {
			return
		}
		if carries(err.Error()) {
			tb.Errorf("an error at depth %d carries a piece of the password: %T", depth, err)
		}
		// The chain is walked by hand rather than with errors.As, because what
		// is wanted is every error in it rather than one of a known type, and
		// an error can join two chains at once.
		if single, ok := err.(interface{ Unwrap() error }); ok {
			walk(single.Unwrap(), depth+1)
		}
		if several, ok := err.(interface{ Unwrap() []error }); ok {
			for _, each := range several.Unwrap() {
				walk(each, depth+1)
			}
		}
	}
	walk(err, 0)
}

// TestProbeFillsTheDescriptor drives the three answers section 4 allows and
// checks what each of them leaves in the descriptor.
//
// This is the half of the driver a conformance suite cannot reach. The suite
// asks what the store does; these ask what the store says about a server it did
// not configure, which is the thing a caller acts on and the thing a driver is
// most tempted to guess at.
func TestProbeFillsTheDescriptor(t *testing.T) {
	for _, row := range []struct {
		name       string
		mode       configMode
		settings   settings
		probed     bool
		durability iqkvs.Durability
		persistent iqkvs.SupportLevel
		// unverified is whether the limits are published as depending on
		// backend configuration, which a strict requirement refuses.
		unverified bool
		valueLimit int
	}{
		{
			name:       "AppendOnlyFlushedOnEveryWrite",
			mode:       configAnswers,
			settings:   settings{appendOnly: "yes", appendFsync: "always", maxmemory: "noeviction", bulkLimit: "536870912", functions: true},
			probed:     true,
			durability: iqkvs.Fsynced,
			persistent: iqkvs.Native,
			valueLimit: 536870912,
		},
		{
			name:       "AppendOnlyFlushedOnceASecond",
			mode:       configAnswers,
			settings:   settings{appendOnly: "yes", appendFsync: "everysec", maxmemory: "allkeys-lru", bulkLimit: "1048576", functions: true},
			probed:     true,
			durability: iqkvs.OSBuffered,
			persistent: iqkvs.Native,
			// The server was configured to accept a megabyte, so that is what
			// the store publishes rather than the documented default.
			valueLimit: 1048576,
		},
		{
			name:       "SnapshotsOnly",
			mode:       configAnswers,
			settings:   settings{appendOnly: "no", appendFsync: "everysec", save: "900 1", maxmemory: "noeviction", bulkLimit: "536870912"},
			probed:     true,
			valueLimit: 536870912,
			durability: iqkvs.Volatile,
			persistent: iqkvs.Native,
		},
		{
			name:       "NothingWritesTheDataAnywhere",
			mode:       configAnswers,
			settings:   settings{appendOnly: "no", save: "", maxmemory: "allkeys-lru", bulkLimit: "536870912"},
			probed:     true,
			valueLimit: 536870912,
			// The data does not outlive the process, so the capability is not
			// claimed at all rather than claimed and qualified.
			durability: iqkvs.Volatile,
			persistent: iqkvs.Unsupported,
		},
		{
			name:       "AccessControlListRefusesConfig",
			mode:       configDenied,
			settings:   defaultSettings(),
			probed:     false,
			durability: iqkvs.DurabilityUnknown,
			persistent: iqkvs.Unknown,
			unverified: true,
			valueLimit: maxValueBytes,
		},
		{
			name:     "ServerHasNoConfigCommand",
			mode:     configAbsent,
			settings: defaultSettings(),
			// One diagnostic did answer: a server with no FUNCTION command has
			// no Redis Functions, which is a fact rather than a gap, so Probed
			// says something was verified while the support levels say what was
			// not. That pair is what section 4 asks for and no single flag
			// can carry.
			probed:     true,
			durability: iqkvs.DurabilityUnknown,
			persistent: iqkvs.Unknown,
			unverified: true,
			valueLimit: maxValueBytes,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, row.mode, row.settings)
			store := h.open(t)
			d := store.Descriptor()

			if d.Probed != row.probed {
				t.Errorf("Probed is %v, want %v", d.Probed, row.probed)
			}
			if d.Durability != row.durability {
				t.Errorf("durability is %v, want %v", d.Durability, row.durability)
			}
			if got := d.SupportFor(iqkvs.CapPersistent); got != row.persistent {
				t.Errorf("persistent is %v, want %v", got, row.persistent)
			}
			// Whatever the probe found, the policy is the operator's and can
			// change under a running store, so the field never hardens.
			if d.Retention != iqkvs.RetentionBackendConfigured {
				t.Errorf("retention is %v; it is backend-configured whatever the probe read", d.Retention)
			}
			if d.Limits.ConfigDependent != row.unverified {
				t.Errorf("the limits report ConfigDependent=%v, want %v", d.Limits.ConfigDependent, row.unverified)
			}
			if d.Limits.MaxValueBytes != row.valueLimit {
				t.Errorf("the published value limit is %d, want %d", d.Limits.MaxValueBytes, row.valueLimit)
			}
		})
	}
}

// TestUnverifiedCapabilityFailsAStrictRequirement is the consequence of the
// table above, from the caller's side.
//
// Reporting a capability as unknown is only worth anything if something acts on
// it. A strict requirement is what does: a caller that must not proceed without
// a guarantee is refused, rather than being given a store that may or may not
// keep it.
func TestUnverifiedCapabilityFailsAStrictRequirement(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	store := h.open(t)

	strict := iqkvs.Requirements{Capabilities: iqkvs.CapPersistent, Strict: true}
	if err := iqkvs.Require(store, strict); err == nil {
		t.Error("a strict requirement for an unverified capability was met")
	}

	// The same requirement over a store whose probe answered is met, so the
	// refusal above is about the probe rather than about the requirement.
	answering := newHarness(t, configAnswers, defaultSettings())
	if err := iqkvs.Require(answering.open(t), strict); err != nil {
		t.Errorf("a strict requirement for a verified capability was refused: %v", err)
	}
}

// TestProbeIsOffOverABorrowedClient checks section 4's default.
//
// A driver handed a client it did not create should not issue administrative
// commands the caller never asked for, with credentials that may not permit
// them. So a borrowed client is not probed unless somebody says otherwise, and
// everything the probe would have decided is reported as unknown.
func TestProbeIsOffOverABorrowedClient(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	store, _ := h.borrowed(t)
	d := iqkvs.Inspect(store)
	if d.Probed {
		t.Error("a store over a borrowed client probed the server without being asked")
	}
	if d.SupportFor(iqkvs.CapPersistent) != iqkvs.Unknown {
		t.Errorf("persistent is %v over an unprobed store, want unknown", d.SupportFor(iqkvs.CapPersistent))
	}
	if !d.Limits.ConfigDependent {
		t.Error("an unprobed store does not mark its limits as depending on configuration")
	}
}

// TestProbeOffLeavesEverythingUnknown checks the other route to the same place.
func TestProbeOffLeavesEverythingUnknown(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t, WithProbe(false))

	d := store.Descriptor()
	if d.Probed {
		t.Error("a store whose probe was turned off reports itself as probed")
	}
	if d.Durability != iqkvs.DurabilityUnknown {
		t.Errorf("durability is %v with the probe off, want unknown", d.Durability)
	}
	if report := store.ProbeReport(); report.Ran {
		t.Errorf("the probe ran although it was turned off: %+v", report)
	}
}

// TestProbeReportNamesWhatWasRefused checks the report an operator reads when a
// capability is unknown.
//
// Unknown on its own does not say why. The difference between a command the
// credentials may not run and a command that failed is the difference between a
// deployment that is correctly locked down and one that is broken, and only one
// of them is worth somebody's attention.
func TestProbeReportNamesWhatWasRefused(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	report := h.open(t).ProbeReport()

	if !report.Ran {
		t.Fatal("the probe did not run")
	}
	if len(report.Answered) != 0 {
		t.Errorf("a refused probe reported answers: %v", report.Answered)
	}
	if len(report.Denied) != probeDiagnostics {
		t.Errorf("the probe reported %d refusals, want all %d diagnostics: %v",
			len(report.Denied), probeDiagnostics, report.Denied)
	}
	if len(report.Errors) != 0 {
		t.Errorf("a refusal was reported as a failure: %v", report.Errors)
	}
	for _, command := range report.Denied {
		if !slices.ContainsFunc([]string{"CONFIG GET", "FUNCTION LIST"}, func(prefix string) bool {
			return len(command) >= len(prefix) && command[:len(prefix)] == prefix
		}) {
			t.Errorf("the report names %q, which is not one of the diagnostics", command)
		}
	}
}

// TestProbeIssuesEachDiagnosticOnce is the evidence that this driver adds no
// retry of its own to the one thing it does before returning a store.
//
// Nothing in this repository retries on the caller's behalf: the retry class in
// the error says whether a retry could help and the decision is the caller's. A
// probe that retried a refusal would issue four commands and report one, and
// nothing else in the tree would notice.
func TestProbeIssuesEachDiagnosticOnce(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	before := h.server.Server().TotalCommands()
	h.open(t)
	after := h.server.Server().TotalCommands()

	// The handshake is the client library's and varies with its version, so
	// what is asserted is the shape: four diagnostics and a ping, issued once
	// each, is five commands, and a retry of any of them shows as more.
	if issued := after - before; issued > probeDiagnostics+1+handshakeAllowance {
		t.Errorf("opening a store issued %d commands, which is more than the ping, the %d diagnostics and the handshake",
			issued, probeDiagnostics)
	}
}

// probeDiagnostics is how many read-only commands the probe issues, which is
// the number section 4's list comes to for this backend.
const probeDiagnostics = 5

// handshakeAllowance is how many commands the client library may spend
// establishing its connections before this driver issues anything.
//
// It is generous on purpose: the point of the count above is to catch a retry
// loop, which multiplies the commands, rather than to pin a client library's
// handshake, which is not this driver's to pin.
const handshakeAllowance = 12

// TestReprobeDoesNotChangeTheDescriptor checks the rule that makes a descriptor
// worth reading.
//
// Section 4 makes a descriptor constant for the store's lifetime, so a
// re-probe that wrote what it learnt into the published value would break every
// caller holding one. What changed reaches the caller through the report.
func TestReprobeDoesNotChangeTheDescriptor(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	before := store.Descriptor()

	if err := store.Ping(t.Context()); err != nil {
		t.Fatalf("ping: %v", err)
	}
	// The server's persistence changes under the running store, which is what
	// an operator editing a configuration file does.
	h.settings.appendOnly = "yes"
	h.settings.appendFsync = "always"

	report := store.Reprobe(t.Context())
	if len(report.Answered) == 0 {
		t.Fatalf("the re-probe answered nothing: %+v", report)
	}
	if got := store.Descriptor(); !descriptorsEqual(before, got) {
		t.Errorf("the descriptor changed after a re-probe:\nbefore %+v\nafter  %+v", before, got)
	}
	if before.Durability != iqkvs.Fsynced && store.Descriptor().Durability == iqkvs.Fsynced {
		t.Error("the re-probe published what it learnt, which section 4 forbids")
	}
}

// descriptorsEqual compares two descriptors field by field, for the constancy
// rule.
func descriptorsEqual(a, b iqkvs.Descriptor) bool {
	if a.Driver != b.Driver || a.Implementation != b.Implementation || a.Revision != b.Revision ||
		a.Profile != b.Profile || a.Capabilities != b.Capabilities || a.Probed != b.Probed ||
		a.CounterEncoding != b.CounterEncoding || a.TxnIsolation != b.TxnIsolation ||
		a.Retention != b.Retention || a.Durability != b.Durability || a.Consistency != b.Consistency ||
		a.Atomicity != b.Atomicity || a.Ordering != b.Ordering || a.Expiration != b.Expiration ||
		a.TTL != b.TTL || a.Scan != b.Scan || a.Watch != b.Watch || a.Limits != b.Limits ||
		len(a.Support) != len(b.Support) || !slices.Equal(a.Notes, b.Notes) {
		return false
	}
	for capability, level := range a.Support {
		if b.Support[capability] != level {
			return false
		}
	}
	return true
}

// TestOpenSurvivesAServerThatRefusesEverything checks that a refused probe is
// not a failed Open.
//
// A deployment whose credentials may not run CONFIG is a correctly locked-down
// deployment, and the store it opens works. What it may not do is claim the
// capabilities that command would have verified, which the table above decides.
func TestOpenSurvivesAServerThatRefusesEverything(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	store := h.open(t)

	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("writing to a store whose probe was refused: %v", err)
	}
	value, found, err := store.Get(t.Context(), "k")
	if err != nil || !found || string(value) != "v" {
		t.Fatalf("reading it back: %q found=%v err=%v", value, found, err)
	}
	if errors.Is(err, iqkvs.ErrUnsupported) {
		t.Error("a refused probe made an ordinary operation unsupported")
	}
}
