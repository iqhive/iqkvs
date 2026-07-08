package dynamodb_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/kvtest"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestAPlaintextEndpointIsLocalOrAskedFor holds the endpoint to one rule: an
// http:// endpoint reaches this machine, or the configuration says in a field
// named for what it costs that it may reach another.
//
// Endpoint accepted http:// for any host. A request to DynamoDB is signed
// rather than encrypted, so over plain HTTP every key, every value and the
// session token of temporary credentials crossed the network in cleartext, and
// a signed request can be replayed by whoever saw it. DynamoDB Local is what
// the field exists for, and it is on localhost, so that stays accepted with
// nothing said.
func TestAPlaintextEndpointIsLocalOrAskedFor(t *testing.T) {
	base := dynamodb.Config{Region: "eu-west-1", Table: "sessions"}

	for _, endpoint := range []string{
		"http://localhost:8000", "http://127.0.0.1:8000", "http://[::1]:8000", "http://dynamodb.localhost:8000",
		"https://dynamodb.eu-west-1.amazonaws.com", "https://dynamodb.internal:8443",
	} {
		cfg := base
		cfg.Endpoint = endpoint
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s was refused: %v", endpoint, err)
		}
	}

	for _, endpoint := range []string{
		"http://dynamodb.internal:8000", "http://10.0.0.7:8000", "http://dynamodb-local:8000", "HTTP://dynamodb.internal",
	} {
		cfg := base
		cfg.Endpoint = endpoint
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s, plaintext to another machine, returned %v", endpoint, err)
		}
		cfg.InsecurePlaintext = true
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s with InsecurePlaintext was refused: %v", endpoint, err)
		}
	}

	// The SDK configuration's own base endpoint is the same address by
	// another route, and config.LoadDefaultConfig fills it from
	// AWS_ENDPOINT_URL, so it is held to the same rule.
	cfg := base
	cfg.AWS = &aws.Config{Region: "eu-west-1", BaseEndpoint: aws.String("http://dynamodb.internal:8000")}
	if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a plaintext base endpoint in the SDK configuration returned %v", err)
	}
	cfg.Endpoint = "https://dynamodb.internal:8443"
	if err := cfg.Validate(); err != nil {
		t.Errorf("Endpoint replaces the SDK's base endpoint, and an https one was refused: %v", err)
	}

	// A connection string cannot say InsecurePlaintext, for the reason no
	// connection string can turn verification off.
	c, err := dynamodb.ConfigFromDSN(mustParse(t, "dynamodb://eu-west-1/sessions?endpoint=http%3A%2F%2Fdynamodb.internal%3A8000"))
	if err == nil {
		err = c.Validate()
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a connection string naming a plaintext endpoint on another machine returned %v", err)
	}
	if st, err := dynamodb.OpenDSN(t.Context(), mustParse(t, "dynamodb://eu-west-1/sessions?endpoint=http%3A%2F%2Fdynamodb.internal%3A8000")); err == nil {
		_ = iqkvs.Close(st)
		t.Error("OpenDSN opened a store over plaintext to another machine")
	}
}

// TestTheStartupRecordSaysTheEndpointIsPlaintext decides that a store opened
// over plain HTTP says so where an operator reads, and says so conspicuously
// when it is to another machine by permission.
//
// The endpoint names a host that is not this machine and the SDK's HTTP client
// dials the fake service whatever host it is asked for, so the store really is
// configured for plaintext to another machine and really does open.
func TestTheStartupRecordSaysTheEndpointIsPlaintext(t *testing.T) {
	f := newFakeService(t)
	addr := strings.TrimPrefix(f.srv.URL, "http://")
	var dialer net.Dialer
	redirected := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
	}}
	t.Cleanup(redirected.CloseIdleConnections)

	for _, tc := range []struct {
		name, endpoint string
		insecure       bool
		want           []string
	}{
		{"Loopback", f.srv.URL, false, []string{"plaintext=true", "insecure_plaintext=false"}},
		{"AnotherMachineByPermission", "http://dynamodb.internal:8000", true, []string{"plaintext=true", "insecure_plaintext=true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			cfg := dynamodb.Config{
				Table:             "items",
				Endpoint:          tc.endpoint,
				InsecurePlaintext: tc.insecure,
				AWS: &aws.Config{
					Region:      "local",
					Credentials: credentials.NewStaticCredentialsProvider("id", "secret", ""),
					HTTPClient:  redirected,
					Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
				},
				Logger: slog.New(slog.NewTextHandler(&logged, nil)),
			}
			s, err := dynamodb.Open(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			for _, want := range tc.want {
				if !strings.Contains(logged.String(), want) {
					t.Errorf("the startup record does not say %s", want)
				}
			}
			if tc.insecure && !strings.Contains(s.String(), "InsecurePlaintext: true") {
				t.Error("the store's rendering does not say plaintext to another machine was permitted")
			}
		})
	}
}

// TestNothingThisDriverBuildsPrintsACredential holds the configuration and the
// store to carrying no AWS credential through any way out of a program.
//
// Config.AWS is where a caller hands this driver its credentials, and Config
// had no printing method: every verb package fmt does not ask a Stringer about,
// %c and %q among them, made it report the verb by walking the configuration
// from the top, through the SDK configuration to the static credentials and
// the secret access key and session token in them. A Store kept its Config by
// value in an unexported field, which package fmt walks without asking it
// anything.
//
// Every rendering is compared between two values that differ only in their
// credentials, which catches a credential in any form a printer gives it, and a
// plain search for each credential's text rides along to say which way it
// leaked. A struct holding each value is rendered too, because a program keeps
// its configuration in a struct of its own and prints that.
func TestNothingThisDriverBuildsPrintsACredential(t *testing.T) {
	const (
		secret = "wJalrXUtnFEMI-dynamodb-secret-key"
		token  = "IQoJb3JpZ2luX2VjE-session-token"
		other  = "a-different-credential-of-another-length"
	)
	configuration := func(secret, token string) dynamodb.Config {
		return dynamodb.Config{
			Region:   "eu-west-1",
			Table:    "sessions",
			Endpoint: "https://dynamodb.eu-west-1.amazonaws.com",
			AWS: &aws.Config{
				Region:      "eu-west-1",
				Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", secret, token),
			},
		}
	}

	f := newFakeService(t)
	withCredentials := func(secret, token string) func(*dynamodb.Config) {
		return func(c *dynamodb.Config) {
			c.AWS.Credentials = credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", secret, token)
		}
	}
	oneStore, twoStore := f.open(t, withCredentials(secret, token)), f.open(t, withCredentials(other, other))

	type holder struct {
		Name   string
		Config dynamodb.Config
		Store  *dynamodb.Store
	}
	for _, pair := range []struct {
		name     string
		one, two any
	}{
		{"the configuration", configuration(secret, token), configuration(other, other)},
		{"a pointer to the configuration", new(configuration(secret, token)), new(configuration(other, other))},
		{"the store", oneStore, twoStore},
		{
			"a struct holding the configuration and the store",
			holder{Name: "sessions", Config: configuration(secret, token), Store: oneStore},
			holder{Name: "sessions", Config: configuration(other, other), Store: twoStore},
		},
	} {
		t.Run(pair.name, func(t *testing.T) {
			assertRendersNoSecret(t, pair.one, pair.two, secret, token)
		})
	}

	// A store reached through somebody else's unexported field is one package
	// fmt will not ask anything, and a verb that does not suit a pointer makes
	// it walk the store from the top. Its renderings carry addresses, which
	// differ between two stores, so they are searched rather than compared.
	t.Run("the store inside another type's unexported field", func(t *testing.T) {
		type hidden struct{ store *dynamodb.Store }
		for what, text := range renderingsOf(t, hidden{oneStore}) {
			for i, credential := range []string{secret, token} {
				if strings.Contains(text, credential) {
					t.Errorf("%s carries credential %d, of %d bytes, in a rendering of %d bytes that is not printed here", what, i, len(credential), len(text))
				}
			}
		}
	})
}

// TestTheClientTheEscapeHatchReturnsPrintsNoCredential holds the client a
// store builds, which Store.Client and Store.Unwrap hand a caller, to carrying
// no AWS credential through any way out of a program, and holds the SDK to
// still signing every request with those credentials.
//
// The SDK's client keeps the credentials provider it was given in its options,
// by value, and the SDK's static provider is a struct holding the secret access
// key and the session token, so every verb printed both: package fmt follows
// the pointer it is handed and walks everything below it, unexported fields
// included. The SDK's credentials cache, which config.LoadDefaultConfig puts
// around every provider it resolves, is a pointer, and it printed them too,
// under every verb that does not suit a pointer, because package fmt reports
// such a verb by printing the pointer again from the top, and the cache keeps
// the static provider by value.
//
// The client is printed after a request has gone through it, so that whatever
// it keeps once it has signed one is in what is printed, and every request is
// checked against the signature the same credentials give, which is the check
// DynamoDB makes.
func TestTheClientTheEscapeHatchReturnsPrintsNoCredential(t *testing.T) {
	const (
		accessKey = "AKIDESCAPEHATCHEXAMPLE"
		secret    = "escape-hatch-secret-access-key"
		token     = "escape-hatch-session-token"
	)
	static := credentials.NewStaticCredentialsProvider(accessKey, secret, token)
	for _, provider := range []struct {
		name     string
		provider aws.CredentialsProvider
	}{
		{"TheStaticProvider", static},
		{"TheStaticProviderInTheCredentialsCache", aws.NewCredentialsCache(static)},
	} {
		t.Run(provider.name, func(t *testing.T) {
			f := newFakeService(t)
			store := f.open(t, func(c *dynamodb.Config) { c.AWS.Credentials = provider.provider })
			if err := store.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}

			seen := f.seen()
			if len(seen) == 0 {
				t.Fatal("the fake service saw no request, so nothing was signed")
			}
			want := aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret, SessionToken: token}
			for i, r := range seen {
				if r.header.Get("X-Amz-Security-Token") != token {
					t.Errorf("request %d (%s) did not carry the session token the configuration names", i, r.op)
				}
				if !signedWith(t, r, want) {
					t.Errorf("request %d (%s) is not signed with the credentials the configuration names", i, r.op)
				}
			}

			client := store.Client()
			for _, printed := range []struct {
				name  string
				value any
			}{
				{"the client", client},
				{"the client Unwrap returns", store.Unwrap()},
				{"the client inside another type's unexported field", kvtest.Hidden(client)},
				{"a copy of the client's options", client.Options()},
				{"the credentials provider in the client's options", client.Options().Credentials},
			} {
				for what, text := range renderingsOf(t, printed.value) {
					for i, credential := range []string{secret, token} {
						for _, form := range printedFormsOf(credential) {
							if strings.Contains(text, form) {
								t.Errorf("%s, %s, carries credential %d, of %d bytes, in a rendering of %d bytes that is not printed here",
									printed.name, what, i, len(credential), len(text))
							}
						}
					}
				}
			}

			// The provider in the client's options is still the caller's
			// provider to the SDK's own way of asking which provider a client
			// has, and still says where its credentials came from.
			held := client.Options().Credentials
			if !aws.IsCredentialsProvider(held, credentials.StaticCredentialsProvider{}) {
				t.Error("the SDK no longer recognises the client's provider as the static provider it was given")
			}
			if source, ok := held.(aws.CredentialProviderSource); !ok || len(source.ProviderSources()) == 0 {
				t.Error("the client's provider no longer says where its credentials came from")
			}
		})
	}
}

// TestTheAnonymousProviderStillSignsNothing holds the provider the store puts
// behind its own pointers to the SDK's reading of anonymous credentials, which
// is a request sent unsigned. The SDK finds them by asking
// aws.IsCredentialsProvider, which the wrapper answers for what it wraps;
// asked about the wrapper itself, the SDK would sign with credentials whose
// Retrieve always fails, and Open would fail with it.
func TestTheAnonymousProviderStillSignsNothing(t *testing.T) {
	f := newFakeService(t)
	store := f.open(t, func(c *dynamodb.Config) { c.AWS.Credentials = aws.AnonymousCredentials{} })
	if err := store.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	seen := f.seen()
	if len(seen) == 0 {
		t.Fatal("the fake service saw no request")
	}
	for i, r := range seen {
		if r.header.Get("Authorization") != "" {
			t.Errorf("request %d (%s) was signed, with anonymous credentials", i, r.op)
		}
	}
}

// printedFormsOf is a credential as package fmt can write it: as its text, and
// as the hexadecimal %x and %X write a string in.
func printedFormsOf(credential string) []string {
	encoded := hex.EncodeToString([]byte(credential))
	return []string{credential, encoded, strings.ToUpper(encoded)}
}

// signedWith reports whether a request the fake service received carries the
// signature that Signature Version 4 gives it under creds, which is the check
// DynamoDB makes, over the headers the request says it signed.
func signedWith(t *testing.T, r request, creds aws.Credentials) bool {
	t.Helper()
	authorization := r.header.Get("Authorization")
	_, list, ok := strings.Cut(authorization, "SignedHeaders=")
	if !ok {
		return false
	}
	list, _, _ = strings.Cut(list, ",")
	at, err := time.Parse("20060102T150405Z", r.header.Get("X-Amz-Date"))
	if err != nil {
		return false
	}
	again, err := http.NewRequestWithContext(t.Context(), r.method, "http://"+r.host+r.uri, bytes.NewReader(r.raw))
	if err != nil {
		t.Fatalf("rebuilding the request: %v", err)
	}
	for name := range strings.SplitSeq(list, ";") {
		if name != "host" && name != "content-length" {
			again.Header[http.CanonicalHeaderKey(name)] = r.header.Values(name)
		}
	}
	sum := sha256.Sum256(r.raw)
	if err := v4.NewSigner().SignHTTP(t.Context(), creds, again, hex.EncodeToString(sum[:]), "dynamodb", "local", at); err != nil {
		t.Fatalf("signing the request again: %v", err)
	}
	return again.Header.Get("Authorization") == authorization
}

// TestTheRenderingSaysWhatTheConfigurationIs holds the redaction to removing
// the credentials and nothing a reader of a startup log needs: which table,
// which region, which endpoint, and what kind of provider holds the
// credentials.
func TestTheRenderingSaysWhatTheConfigurationIs(t *testing.T) {
	cfg := dynamodb.Config{
		Region:   "eu-west-1",
		Table:    "sessions",
		Endpoint: "https://dynamodb.eu-west-1.amazonaws.com",
		AWS:      &aws.Config{Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", "s", "t")},
	}
	rendered := cfg.String()
	for _, want := range []string{
		`Region: "eu-west-1"`, `Table: "sessions"`, `Endpoint: "https://dynamodb.eu-west-1.amazonaws.com"`,
		"Credentials: <credentials.StaticCredentialsProvider>",
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the rendering does not say %s", want)
		}
	}
}

// assertRendersNoSecret fails when any rendering of one differs from the same
// rendering of two, which differs from it only in its credentials, or carries a
// credential's text. What fails is named and never quoted.
func assertRendersNoSecret(t *testing.T, one, two any, secrets ...string) {
	t.Helper()
	first, second := renderingsOf(t, one), renderingsOf(t, two)
	for what, text := range first {
		if text != second[what] {
			t.Errorf("%s differs when only the credentials differ, so it carries some of them; the renderings are %d and %d bytes and neither is printed here",
				what, len(text), len(second[what]))
		}
		for i, secret := range secrets {
			if strings.Contains(text, secret) {
				t.Errorf("%s carries credential %d, of %d bytes, in a rendering of %d bytes that is not printed here", what, i, len(secret), len(text))
			}
		}
	}
}

// renderingsOf is every text a program can get a value out of: each of package
// fmt's verbs, plain and with the plus and hash flags, both of log/slog's
// standard handlers and encoding/json.
func renderingsOf(tb testing.TB, value any) map[string]string {
	tb.Helper()
	out := map[string]string{}
	for _, verb := range []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't'} {
		for _, flag := range []string{"", "+", "#"} {
			format := "%" + flag + string(verb)
			out[format] = fmt.Sprintf(format, value)
		}
	}
	var text, structured strings.Builder
	slog.New(slog.NewTextHandler(&text, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("printed", "value", value)
	slog.New(slog.NewJSONHandler(&structured, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("printed", "value", value)
	out["log/slog's text handler"] = text.String()
	out["log/slog's JSON handler"] = structured.String()
	switch encoded, err := json.Marshal(value); {
	case err != nil:
		// A value the encoder refuses writes nothing, which is not a leak, and
		// the refusal is recorded so that the two values still compare.
		out["encoding/json"] = "refused: " + err.Error()
	default:
		out["encoding/json"] = string(encoded)
	}
	return out
}

// withoutTime drops the record's time, so that two records can be compared.
func withoutTime(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.TimeKey {
		return slog.Attr{}
	}
	return a
}
