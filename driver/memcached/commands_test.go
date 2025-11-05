package memcached

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestTheNativeColumnNamesTheCommandsThatWereSent is the half of the mapping
// gate no toolkit can run.
//
// The toolkit compares capability bits and support levels, which are about what
// the store claims. The Native column is about what the server was asked, and
// only the server can say. It is what stops a meta get from quietly becoming a
// classic one, or an add from becoming a set: both leave the keyspace in the
// same state, both change what the server was told, and only the record of what
// arrived tells them apart.
func TestTheNativeColumnNamesTheCommandsThatWereSent(t *testing.T) {
	cases := []struct {
		name string
		// want is the command the meta protocol must send, as the mapping
		// document's Native column names it. The key is written as %s.
		want string
		run  func(t *testing.T, store Store) error
	}{
		{
			name: "Get",
			want: "mg %s v f c",
			run: func(t *testing.T, store Store) error {
				_, _, err := store.Get(t.Context(), "k")
				return err
			},
		},
		{
			name: "SetTTL",
			want: "ms %s 1 T60 F0 c",
			run: func(t *testing.T, store Store) error {
				return store.SetTTL(t.Context(), "k", []byte("v"), time.Minute)
			},
		},
		{
			name: "Create",
			want: "ms %s 1 ME T0 F0 c",
			run: func(t *testing.T, store Store) error {
				_, err := store.Create(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			},
		},
		{
			name: "Replace",
			want: "ms %s 1 MR T0 F0 c",
			run: func(t *testing.T, store Store) error {
				_, err := store.Replace(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			},
		},
		{
			name: "Delete",
			want: "md %s",
			run: func(t *testing.T, store Store) error {
				return store.Delete(t.Context(), "k")
			},
		},
		{
			name: "Touch",
			want: "mg %s T60",
			run: func(t *testing.T, store Store) error {
				_, err := store.Touch(t.Context(), "k", time.Minute)
				return err
			},
		},
		{
			name: "Persist",
			want: "mg %s T0",
			run: func(t *testing.T, store Store) error {
				_, err := store.Persist(t.Context(), "k")
				return err
			},
		},
		{
			name: "GetAndTouch",
			want: "mg %s v f c T60",
			run: func(t *testing.T, store Store) error {
				_, _, err := store.GetAndTouch(t.Context(), "k", time.Minute)
				return err
			},
		},
		{
			name: "Expiration",
			want: "mg %s t c",
			run: func(t *testing.T, store Store) error {
				_, err := store.Expiration(t.Context(), "k")
				return err
			},
		},
		{
			name: "Exists",
			want: "mg %s",
			run: func(t *testing.T, store Store) error {
				exister, ok := store.(iqkvs.Exister)
				if !ok {
					t.Fatal("the meta store does not implement the existence check")
				}
				_, err := exister.Exists(t.Context(), "k")
				return err
			},
		},
		{
			// A key of its own, because the key every other case acts on holds
			// a value the server will not do arithmetic on.
			name: "Increment",
			want: "ma n D1 N0 J1 v",
			run: func(t *testing.T, store Store) error {
				_, err := store.Increment(t.Context(), "n", 1, 0)
				return err
			},
		},
		{
			name: "Len",
			want: "stats",
			run: func(t *testing.T, store Store) error {
				_, err := store.Len(t.Context())
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, ProtocolMeta)
			store := h.open(t)
			// Something to act on, so that a command is not skipped because the
			// key was not there.
			if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
				t.Fatal(err)
			}

			before := len(h.server.Commands())
			if err := tc.run(t, store); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			sent := h.server.Commands()[before:]
			if len(sent) == 0 {
				t.Fatalf("%s sent nothing", tc.name)
			}
			want := strings.ReplaceAll(tc.want, "%s", "k")
			if sent[0] != want {
				t.Errorf("%s sent %q and the mapping document's Native column names %q", tc.name, sent[0], want)
			}
		})
	}
}

// TestCompareAndSwapUsesTheTokenCommands pins the three commands the version
// capability is made of, which are the ones a caller's data depends on.
func TestCompareAndSwapUsesTheTokenCommands(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
	store := h.open(t)
	ctx := t.Context()

	versioned, ok := store.(iqkvs.VersionedReader)
	if !ok {
		t.Fatal("the meta store does not implement the versioned read")
	}
	swapper, ok := store.(iqkvs.CompareAndSwapper)
	if !ok {
		t.Fatal("the meta store does not implement the compare-and-swap")
	}

	if err := store.Set(ctx, "k", []byte("first")); err != nil {
		t.Fatal(err)
	}
	before := len(h.server.Commands())
	vv, found, err := versioned.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if sent := h.server.Commands()[before:]; sent[0] != "mg k v f c" {
		t.Errorf("the versioned read sent %q", sent[0])
	}

	before = len(h.server.Commands())
	swapped, next, err := swapper.CompareAndSwap(ctx, "k", vv.Version, []byte("second"), iqkvs.WriteOptions{})
	if err != nil || !swapped {
		t.Fatalf("swapped=%v err=%v", swapped, err)
	}
	if next.IsZero() {
		t.Error("a successful swap returned the zero version")
	}
	if sent := h.server.Commands()[before:]; !strings.HasPrefix(sent[0], "ms k 6 T0 F0 C") {
		t.Errorf("the conditional write sent %q, and it must carry the token", sent[0])
	}

	before = len(h.server.Commands())
	deleted, err := swapper.CompareAndDelete(ctx, "k", next)
	if err != nil || !deleted {
		t.Fatalf("deleted=%v err=%v", deleted, err)
	}
	if sent := h.server.Commands()[before:]; !strings.HasPrefix(sent[0], "md k C") {
		t.Errorf("the conditional delete sent %q, and it must carry the token", sent[0])
	}
}

// TestTheClassicProtocolSendsClassicCommands pins the other two text variants'
// Native column, so that the mapping document's claim about them is checked
// rather than read.
func TestTheClassicProtocolSendsClassicCommands(t *testing.T) {
	h := newHarness(t, ProtocolText)
	store := h.open(t)
	ctx := t.Context()

	cases := []struct {
		name string
		want string
		run  func() error
	}{
		{"Set", "set k 0 0 1", func() error { return store.Set(ctx, "k", []byte("v")) }},
		{"Get", "get k", func() error { _, _, err := store.Get(ctx, "k"); return err }},
		{"Create", "add c 0 0 1", func() error {
			_, err := store.Create(ctx, "c", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", "replace k 0 0 1", func() error {
			_, err := store.Replace(ctx, "k", []byte("w"), iqkvs.WriteOptions{})
			return err
		}},
		{"Touch", "touch k 60", func() error { _, err := store.Touch(ctx, "k", time.Minute); return err }},
		{"Delete", "delete k", func() error { return store.Delete(ctx, "k") }},
		{"GetMany", "gets a b", func() error {
			_, err := store.GetMany(ctx, []string{"a", "b"}, nil)
			return err
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(h.server.Commands())
			if err := tc.run(); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			sent := h.server.Commands()[before:]
			if len(sent) == 0 || sent[0] != tc.want {
				t.Errorf("%s sent %v and the mapping document names %q", tc.name, sent, tc.want)
			}
		})
	}
}
