package memcached

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestABorrowedStoreRefusesTransportSecurityRatherThanReadingIt is the answer
// to a question the Redis drivers had to be repaired for, taken one step
// further than they took it.
//
// There, New borrows the whole connection and every field describing how to
// dial reaches nothing, so accepting one is how an operator comes to believe a
// private certificate authority is in force. Here the fields were read, because
// this driver dials a connection of its own beside the borrowed client for the
// stats read that Len depends on and for the probe. Being read is not the same
// as being in force: the store's own requests travel over the lent client,
// which dials however the caller built it and discloses nothing about how, so a
// configuration that said the transport was secured described one connection
// out of two and the wrong one.
//
// So the whole struct is refused here and a secured store is built with Open.
// What decides it is a constructor that fails on a configuration nothing about
// the server makes invalid: the server this runs against is an ordinary
// plaintext one and both cases below would have opened before.
func TestABorrowedStoreRefusesTransportSecurityRatherThanReadingIt(t *testing.T) {
	h := newHarness(t, ProtocolAdapter)
	client := memcache.New(h.server.Addr())
	client.Timeout = 5 * time.Second
	t.Cleanup(func() { _ = client.Close() })

	base := Config{
		Addrs:   []string{h.server.Addr()},
		Timeout: 5 * time.Second,
		Name:    "borrowed",
	}

	for _, c := range []struct {
		name  string
		tls   driverutil.TLS
		field string
	}{
		{
			// The case a reader found: nothing else is set, so nothing about
			// the configuration is self-contradictory and the store opened.
			name:  "SecurityAloneIsRefused",
			tls:   driverutil.TLS{Enabled: true},
			field: "TLS.Enabled",
		},
		{
			// The other half: material set with the switch off, which is
			// refused where the dialler is built and is what makes refusing
			// one field enough to refuse the whole struct. Together the two
			// need no list of field names to fall behind the type.
			name:  "MaterialWithoutSecurityIsRefusedByName",
			tls:   driverutil.TLS{RootCAFile: "testdata/there-is-no-such-file.pem"},
			field: "TLS.Enabled",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := base
			cfg.TLS = c.tls
			store, err := New(t.Context(), client, cfg)
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatal("a borrowed store opened with transport security configured, so an operator setting it believes a transport the lent client may not be using")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the refusal is not a structured invalid-argument error: %v", err)
			}
			if !strings.Contains(err.Error(), c.field) {
				t.Errorf("the refusal does not name the field it refused: %v", err)
			}
		})
	}
}

// TestABorrowedStoreStillReadsTheSettingsItsOwnConnectionUses decides the other
// half of the same question, which the refusal above must not have taken with
// it.
//
// The helper connection this driver opens for the stats read is dialled from
// this configuration, so the settings that describe a dial are still read here
// and refusing them would break Len over a borrowed client. What decides it is
// a store that answers a count over the connection those settings built.
func TestABorrowedStoreStillReadsTheSettingsItsOwnConnectionUses(t *testing.T) {
	h := newHarness(t, ProtocolAdapter)
	client := memcache.New(h.server.Addr())
	client.Timeout = 5 * time.Second
	t.Cleanup(func() { _ = client.Close() })

	store, err := New(t.Context(), client, Config{
		Addrs:       []string{h.server.Addr()},
		Timeout:     5 * time.Second,
		DialTimeout: 5 * time.Second,
		Name:        "borrowed",
	})
	if err != nil {
		t.Fatalf("opening a borrowed store with no transport security: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	counter, ok := store.(iqkvs.Sizer)
	if !ok {
		t.Skip("this store does not advertise a count, so there is nothing here that uses the helper connection")
	}
	if _, err := counter.Len(t.Context()); err != nil {
		t.Errorf("a borrowed store cannot count, so the connection it dials for itself was not built from this configuration: %v", err)
	}
}
