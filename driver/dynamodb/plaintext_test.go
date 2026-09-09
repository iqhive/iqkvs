package dynamodb_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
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
