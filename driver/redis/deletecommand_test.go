package redis

import (
	"context"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/dsn"
)

// TestEveryRemovalUsesTheConfiguredCommand is criterion 37 held to its
// own claim of being one call site.
//
// The claim is not that the line exists; it is that every removal this driver
// performs comes through it, so that a deployment which chooses the other
// command chooses it everywhere. A driver whose Delete honoured the
// configuration and whose DeletePrefix kept sending UNLINK would pass a check
// that only looked at Delete, and would leave the operator who measured the two
// commands with a result that was true of one of their removals.
func TestEveryRemovalUsesTheConfiguredCommand(t *testing.T) {
	for _, row := range []struct {
		name string
		opts []Option
		want string
		// never is the other command, so that a store which sent both would be
		// reported rather than passing on the one the row asked for.
		never string
	}{
		{name: "Default", want: "UNLINK", never: "DEL"},
		{name: "BlockingDelete", opts: []Option{WithBlockingDelete()}, want: "DEL", never: "UNLINK"},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := h.open(t, row.opts...)
			h.warm(t, store)
			recorder := h.record(t)
			ctx := t.Context()

			seed := func(tb testing.TB) {
				tb.Helper()
				for _, key := range []string{"scope:a", "scope:b", "scope:c"} {
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						tb.Fatalf("seeding: %v", err)
					}
				}
			}

			for _, removal := range []struct {
				name string
				call func(context.Context) error
			}{
				{"Delete", func(ctx context.Context) error { return store.Delete(ctx, "scope:a") }},
				{"DeleteMany", func(ctx context.Context) error {
					return store.DeleteMany(ctx, []string{"scope:a", "scope:b"})
				}},
				{"AtomicDeleteMany", func(ctx context.Context) error {
					return store.AtomicDeleteMany(ctx, []string{"{one}a", "{one}b"})
				}},
				{"DeletePrefix", func(ctx context.Context) error { return store.DeletePrefix(ctx, "scope:") }},
			} {
				t.Run(removal.name, func(t *testing.T) {
					seed(t)
					recorder.take()
					if err := removal.call(ctx); err != nil {
						t.Fatalf("%s: %v", removal.name, err)
					}
					arrived := commandNames(recorder.take())
					if !slices.Contains(arrived, row.want) {
						t.Errorf("the server received %v, and this configuration removes with %s", arrived, row.want)
					}
					if slices.Contains(arrived, row.never) {
						t.Errorf("the server received %s, which this configuration does not use: %v", row.never, arrived)
					}
				})
			}

			t.Run("CompareAndSwapStore", func(t *testing.T) {
				// A compare-and-swap store is a different store over the same
				// configuration, and its removals go through the same line. The
				// programs it runs are not part of this: a program is cached by
				// the text of its source, so a text that varied with this flag
				// would be two programs rather than one, and the mapping
				// document says which removals are the program's.
				subject := casSubject{mode: CASSidecar, versioning: true}
				cas := subject.openCASWith(t, h, row.opts...)
				if err := cas.Set(ctx, "swapped", []byte("v")); err != nil {
					t.Fatalf("seeding the compare-and-swap store: %v", err)
				}
				recorder.take()
				if err := cas.Delete(ctx, "swapped"); err != nil {
					t.Fatalf("removing through the compare-and-swap store: %v", err)
				}
				arrived := commandNames(recorder.take())
				if !slices.Contains(arrived, row.want) {
					t.Errorf("the compare-and-swap store received %v, and this configuration removes with %s", arrived, row.want)
				}
				if slices.Contains(arrived, row.never) {
					t.Errorf("the compare-and-swap store received %s, which this configuration does not use: %v", row.never, arrived)
				}
			})
		})
	}
}

// TestTheDeleteCommandIsNotAConnectionStringParameterByAccident holds the
// parameter to the grammar it is generated into.
//
// criterion 37 is a deployment's decision rather than a caller's, which is why it is a
// connection-string parameter at all: an operator who has measured their own
// values changes it where they configure the address rather than in the
// program. This decides that the generated parser really reads it, because a
// field whose tag was dropped would still compile and would silently ignore
// whatever an operator wrote.
func TestTheDeleteCommandIsNotAConnectionStringParameterByAccident(t *testing.T) {
	for _, row := range []struct {
		name     string
		raw      string
		blocking bool
	}{
		{"Named", "redis://localhost:6379/0?blockingdelete=true", true},
		{"NamedAsNo", "redis://localhost:6379/0?blockingdelete=false", false},
		{"NotNamed", "redis://localhost:6379/0", false},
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
			if cfg.BlockingDelete != row.blocking {
				t.Errorf("the configuration removes with a blocking delete: %v, want %v", cfg.BlockingDelete, row.blocking)
			}
		})
	}
}
