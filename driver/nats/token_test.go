package nats_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/dsn"
)

// TestATokenAuthenticates decides that token authentication works the way the
// client library reads it.
//
// The client library reads a userinfo with no password, nats://token@host, as
// a token. This driver read the same string's userinfo into Username and sent
// it as a user with an empty password, so a server that authenticates by token
// refused every store opened from such a string with an authorization
// violation, and the only way to reach one was to write the token into a
// server address. The server here requires a token, so the store opens only if
// the token is sent as one.
func TestATokenAuthenticates(t *testing.T) {
	const token = "s3cr3t-token-5d2a"
	srv, bucket := startTokenServer(t, token)
	addr := srv.Addr().String()

	t.Run("FromAConnectionString", func(t *testing.T) {
		u, err := dsn.Parse("nats://" + token + "@" + addr + "/" + bucket)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Token != token || cfg.Username != "" {
			t.Errorf("the userinfo was read as a user of %d bytes and a token of %d bytes, not as the %d-byte token",
				len(cfg.Username), len(cfg.Token), len(token))
		}
		store, err := nats.OpenDSN(t.Context(), u)
		if err != nil {
			t.Fatalf("a store opened from a connection string carrying a token was refused: %v", err)
		}
		_ = iqkvs.Close(store)
	})

	t.Run("FromTheConfiguration", func(t *testing.T) {
		var logged bytes.Buffer
		store, err := nats.Open(t.Context(), nats.Config{
			Servers: []string{addr}, Bucket: bucket, Token: token,
			Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		})
		if err != nil {
			t.Fatalf("a store configured with the token was refused: %v", err)
		}
		rendered := store.String()
		_ = store.Close()
		if !strings.Contains(logged.String(), "auth=token") {
			t.Error("the startup record does not say the store authenticates by token")
		}
		for what, text := range map[string]string{"the startup record": logged.String(), "the store's rendering": rendered} {
			if strings.Contains(text, token) {
				t.Errorf("%s carries the %d-byte token, in %d bytes that are not printed here", what, len(token), len(text))
			}
		}
		if !strings.Contains(rendered, "Token: ***") {
			t.Error("the store's rendering does not say a token is configured")
		}
	})

	t.Run("AWrongTokenIsRefusedWithoutBeingQuoted", func(t *testing.T) {
		const wrong = "not-the-token-8e1f"
		_, err := nats.Open(t.Context(), nats.Config{
			Servers: []string{addr}, Bucket: bucket, Token: wrong, ConnectTimeout: 2 * time.Second,
		})
		if err == nil {
			t.Fatal("a store with the wrong token was opened")
		}
		if strings.Contains(err.Error(), wrong) {
			t.Errorf("the refusal carries the %d-byte token, in %d bytes that are not printed here", len(wrong), len(err.Error()))
		}
	})

	t.Run("AUserAndATokenAreRefused", func(t *testing.T) {
		err := nats.Config{Servers: []string{addr}, Bucket: bucket, Username: "svc", Token: token}.Validate()
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("a user name beside a token returned %v", err)
		}
		if err != nil && strings.Contains(err.Error(), token) {
			t.Error("the refusal carries the token")
		}
	})

	t.Run("AUserWithAPasswordIsStillAUser", func(t *testing.T) {
		u, err := dsn.Parse("nats://svc:" + token + "@" + addr + "/" + bucket)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Username != "svc" || cfg.Password != token || cfg.Token != "" {
			t.Errorf("a user and a password were read as a user of %d bytes, a password of %d bytes and a token of %d bytes",
				len(cfg.Username), len(cfg.Password), len(cfg.Token))
		}
	})
}

// startTokenServer starts a JetStream server that authenticates clients by a
// token, with a bucket on it, and returns the server and the bucket's name.
func startTokenServer(tb testing.TB, token string) (*server.Server, string) {
	tb.Helper()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: tb.TempDir(), NoLog: true, NoSigs: true,
		Authorization: token,
	})
	if err != nil {
		tb.Fatalf("configuring a server that requires a token: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		tb.Fatal("the server that requires a token did not become ready")
	}
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	conn, err := natsgo.Connect(srv.ClientURL(), natsgo.Token(token))
	if err != nil {
		tb.Fatalf("connecting to create a bucket: %v", err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const bucket = "tokened"
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, Storage: jetstream.MemoryStorage}); err != nil {
		tb.Fatalf("creating the bucket: %v", err)
	}
	return srv, bucket
}
