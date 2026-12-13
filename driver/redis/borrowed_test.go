package redis

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// TestEveryTransportSecurityFieldIsRefusedOverABorrowedClient closes the gap a
// hand-written list of field names left.
//
// New is documented as refusing by name every field that describes how to dial,
// and the list it refused collapsed the whole transport security struct into its
// Enabled field. Six sub-fields under it were accepted and then ignored, so an
// operator who named a private certificate authority on a borrowed client
// believed a private authority was in force and nothing read the field. Each of
// them is a row here, and the refusal has to name the sub-field rather than the
// struct, because an operator reading it has to know which of their settings was
// the one being thrown away.
func TestEveryTransportSecurityFieldIsRefusedOverABorrowedClient(t *testing.T) {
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
		name  string
		tls   TLS
		field string
	}{
		{"Enabled", TLS{Enabled: true}, "TLS.Enabled"},
		{"ServerName", TLS{ServerName: "redis.example"}, "TLS.ServerName"},
		{"RootCAFile", TLS{RootCAFile: "/etc/pki/private-ca.pem"}, "TLS.RootCAFile"},
		{"RootCAPEM", TLS{RootCAPEM: []byte("-----BEGIN CERTIFICATE-----")}, "TLS.RootCAPEM"},
		{"ClientCertFile", TLS{ClientCertFile: "/etc/pki/client.pem"}, "TLS.ClientCertFile"},
		{"ClientKeyFile", TLS{ClientKeyFile: "/etc/pki/client.key"}, "TLS.ClientKeyFile"},
		{"ClientCertPEM", TLS{ClientCertPEM: []byte("-----BEGIN CERTIFICATE-----")}, "TLS.ClientCertPEM"},
		{"ClientKeyPEM", TLS{ClientKeyPEM: []byte("-----BEGIN EC PRIVATE KEY-----")}, "TLS.ClientKeyPEM"},
		{"MinVersion", TLS{MinVersion: 0x0304}, "TLS.MinVersion"},
		{"InsecureSkipVerify", TLS{InsecureSkipVerify: true}, "TLS.InsecureSkipVerify"},
	} {
		t.Run(row.name, func(t *testing.T) {
			store, err := New(t.Context(), client, Config{Name: "borrowed", TLS: row.tls})
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatalf("a borrowed store accepted %s, which nothing reads; an operator setting it believes a transport they do not have", row.field)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the refusal is not a structured invalid-argument error: %v", err)
			}
			if !strings.Contains(err.Error(), row.field) {
				t.Errorf("the refusal does not name %s, so an operator cannot tell which setting was ignored: %v", row.field, err)
			}
		})
	}
}

// TestABorrowedStoreStillReadsWhatItIsDocumentedToRead is the other half.
//
// A refusal that refused everything would pass the table above and leave New
// unusable, so the fields the store really does read are named here. They are
// the list borrowedFields returns, exercised through the constructor rather than
// asserted against itself.
func TestABorrowedStoreStillReadsWhatItIsDocumentedToRead(t *testing.T) {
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

	probe := false
	store, err := New(t.Context(), client, Config{
		Name:              "borrowed",
		HealthTimeout:     time.Second,
		ProbeServer:       &probe,
		AllowEmptyKey:     true,
		AllowFlush:        true,
		BlockingDelete:    true,
		ScanBatchSize:     64,
		MaxKeysPerRequest: 32,
	})
	if err != nil {
		t.Fatalf("a borrowed store refused the configuration it is documented to read: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
}

// borrowedOn is a client somebody else built, on a logical database of theirs.
func borrowedOn(tb testing.TB, h *harness, database int) rueidis.Client {
	tb.Helper()
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{h.server.Addr()},
		SelectDB:          database,
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(client.Close)
	return client
}

// clientInfo answers CLIENT INFO as a server would for a connection, which the
// in-process one does not.
func clientInfo(reply string) func(*server.Peer, string, []string) bool {
	return func(c *server.Peer, cmd string, args []string) bool {
		if cmd != "CLIENT" || len(args) == 0 || !strings.EqualFold(args[0], "INFO") {
			return false
		}
		c.WriteBulk(reply)
		return true
	}
}

// TestAWatchOverABorrowedClientReadsItsDatabasesChannels is the feed that used
// to be silent.
//
// A notification's channel names the logical database, and the client's owner
// chose that. A store that assumed zero subscribed successfully to channels
// nobody publishes its changes on.
func TestAWatchOverABorrowedClientReadsItsDatabasesChannels(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	h.recordAnswering(t, clientInfo("id=7 addr=127.0.0.1:1 name=db=9 db=3 sub=0 resp=3 user=default\n"))
	store, err := NewWatching(t.Context(), borrowedOn(t, h, 3), Config{Name: "borrowed"}, WithProbe(true))
	if err != nil {
		t.Fatalf("opening a watch over a borrowed client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	sub := watchInBackground(t, store, iqkvs.WatchOptions{})
	deadline := time.Now().Add(5 * time.Second)
	for h.server.Publish("__keyspace@3__:changed", watchEventSet) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("nothing subscribed to the channels of the client's own database")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case event := <-sub.events:
		if event.Key != "changed" {
			t.Errorf("the event names %q", event.Key)
		}
	case err := <-sub.errs:
		t.Fatalf("the subscription ended: %v", err)
	case <-time.After(5 * time.Second):
		t.Error("a change in the client's own database was not delivered")
	}
}

// TestAWatchOverABorrowedClientIsRefusedWhenItsDatabaseIsUnknown decides that
// the database is never guessed at.
func TestAWatchOverABorrowedClientIsRefusedWhenItsDatabaseIsUnknown(t *testing.T) {
	for _, row := range []struct {
		name   string
		answer func(*server.Peer, string, []string) bool
	}{
		{"TheServerRefusesTheCommand", nil},
		{"TheReplyNamesNoDatabase", clientInfo("id=7 addr=127.0.0.1:1")},
		{"TheReplyNamesSomethingElse", clientInfo("id=7 db=many")},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, watchSettings())
			h.recordAnswering(t, row.answer)
			client := borrowedOn(t, h, 3)
			_, err := NewWatching(t.Context(), client, Config{Name: "borrowed"}, WithProbe(true))
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Fatalf("the watch opened or failed with %v, want a refusal", err)
			}
			if !strings.Contains(err.Error(), "CLIENT INFO") {
				t.Errorf("the refusal does not name what is missing: %v", err)
			}
			if err := client.Do(t.Context(), client.B().Ping().Build()).Error(); err != nil {
				t.Errorf("the refusal closed a client it did not own: %v", err)
			}
		})
	}
}
