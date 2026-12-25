package redis

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// versionedSubjects are the candidates that keep a version.
func versionedSubjects() []casSubject {
	var out []casSubject
	for _, subject := range casSubjects() {
		if subject.versioning {
			out = append(out, subject)
		}
	}
	return out
}

// TestAKeyCreatedAgainDoesNotRepeatAVersion is the swap that must not happen.
//
// A caller reads a key and goes away. The key is removed and somebody creates it
// again. If the new life counts from the number the old one did, the caller's
// version matches a value they have never read, and their swap or their delete
// destroys it. Every way a key can go and every way one can come back is here,
// because each is a different program or a different transaction.
func TestAKeyCreatedAgainDoesNotRepeatAVersion(t *testing.T) {
	// The test moves the server's clock itself, by the least a server was
	// measured to take over a removal and a creation. The clock of the machine
	// it runs on may not move at all in that time: Windows' stands still for up
	// to fifteen milliseconds, and the two lives then began on one tick.
	const betweenLives = 3 * time.Microsecond
	firstLife := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	removals := []struct {
		name string
		call func(context.Context, *harness, CASStore) error
	}{
		{"Delete", func(ctx context.Context, _ *harness, s CASStore) error { return s.Delete(ctx, "lives") }},
		{"Expiry", func(ctx context.Context, h *harness, s CASStore) error {
			_, err := s.(iqkvs.Toucher).Touch(ctx, "lives", time.Second)
			h.server.FastForward(2 * time.Second)
			return err
		}},
	}
	creations := []struct {
		name string
		call func(context.Context, CASStore) error
	}{
		{"Set", func(ctx context.Context, s CASStore) error { return s.Set(ctx, "lives", []byte("second life")) }},
		{"SetTTL", func(ctx context.Context, s CASStore) error {
			return s.(iqkvs.TTLWriter).SetTTL(ctx, "lives", []byte("second life"), time.Minute)
		}},
		{"SetMany", func(ctx context.Context, s CASStore) error {
			return s.(iqkvs.BatchWriter).SetMany(ctx, []iqkvs.SetItem{{Key: "lives", Value: []byte("second life")}})
		}},
		{"AtomicSetMany", func(ctx context.Context, s CASStore) error {
			return s.(iqkvs.AtomicBatcher).AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "lives", Value: []byte("second life")}})
		}},
		{"Create", func(ctx context.Context, s CASStore) error {
			_, err := s.(iqkvs.ConditionalWriter).Create(ctx, "lives", []byte("second life"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwap", func(ctx context.Context, s CASStore) error {
			_, _, err := s.(iqkvs.CompareAndSwapper).CompareAndSwap(ctx, "lives", iqkvs.Version{}, []byte("second life"), iqkvs.WriteOptions{})
			return err
		}},
	}
	for _, subject := range versionedSubjects() {
		for _, removal := range removals {
			for _, creation := range creations {
				t.Run(subject.name()+"/"+removal.name+"/"+creation.name, func(t *testing.T) {
					h := newHarness(t, configAnswers, defaultSettings())
					subject.drive(t, h)
					store := subject.openCAS(t, h)
					ctx := t.Context()
					h.server.SetTime(firstLife)
					if err := creation.call(ctx, store); err != nil {
						t.Fatal(err)
					}
					held, found, err := store.(iqkvs.VersionedReader).GetVersioned(ctx, "lives")
					if err != nil || !found {
						t.Fatalf("reading the first life: found=%v err=%v", found, err)
					}
					if err := removal.call(ctx, h, store); err != nil {
						t.Fatal(err)
					}
					if _, found, err := store.Get(ctx, "lives"); err != nil || found {
						t.Fatalf("the key is still there, so there is no second life: found=%v err=%v", found, err)
					}
					h.server.SetTime(firstLife.Add(betweenLives))
					if err := creation.call(ctx, store); err != nil {
						t.Fatal(err)
					}

					swapper := store.(iqkvs.CompareAndSwapper)
					if swapped, _, err := swapper.CompareAndSwap(ctx, "lives", held.Version, []byte("stale"), iqkvs.WriteOptions{}); err != nil || swapped {
						t.Errorf("a version of the first life swapped the second: swapped=%v err=%v", swapped, err)
					}
					if dropped, err := swapper.CompareAndDelete(ctx, "lives", held.Version); err != nil || dropped {
						t.Errorf("a version of the first life deleted the second: dropped=%v err=%v", dropped, err)
					}
					if value, _, err := store.Get(ctx, "lives"); err != nil || string(value) != "second life" {
						t.Errorf("the second life holds %q: %v", value, err)
					}
				})
			}
		}
	}
}

// TestAVersionAnEarlierReleaseWroteMovesOnByOne holds the data already on a
// server to being this driver's still.
func TestAVersionAnEarlierReleaseWroteMovesOnByOne(t *testing.T) {
	for _, subject := range versionedSubjects() {
		// The last is past the range a version is exact in when a program
		// writes it with Lua's own conversion, which keeps fourteen digits.
		for _, version := range []int64{1, 41, 100000000000001, 1780000000000123} {
			t.Run(subject.name()+"/"+strconv.FormatInt(version, 10), func(t *testing.T) {
				h := newHarness(t, configAnswers, defaultSettings())
				subject.drive(t, h)
				store := subject.openCAS(t, h)
				ctx := t.Context()
				client := store.Client()
				stored := "before"
				if representationOf(subject) == repEnvelope {
					stored = string(rediswire.EncodeEnvelope(version, []byte("before")))
				} else if err := client.Do(ctx, client.B().Set().Key(companionKey("old")).
					Value(strconv.FormatInt(version, 10)).Build()).Error(); err != nil {
					t.Fatal(err)
				}
				if err := client.Do(ctx, client.B().Set().Key("old").Value(stored).Build()).Error(); err != nil {
					t.Fatal(err)
				}

				read, found, err := store.(iqkvs.VersionedReader).GetVersioned(ctx, "old")
				if err != nil || !found || string(read.Value) != "before" {
					t.Fatalf("the value reads back as %q found=%v err=%v", read.Value, found, err)
				}
				swapped, next, err := store.(iqkvs.CompareAndSwapper).CompareAndSwap(ctx, "old", read.Version, []byte("after"), iqkvs.WriteOptions{})
				if err != nil || !swapped {
					t.Fatalf("the version read was refused: swapped=%v err=%v", swapped, err)
				}
				if !next.Equal(casVersion(version + 1)) {
					t.Errorf("version %d was followed by %v", version, next)
				}
				if err := store.Set(ctx, "old", []byte("again")); err != nil {
					t.Fatal(err)
				}
				read, _, err = store.(iqkvs.VersionedReader).GetVersioned(ctx, "old")
				if err != nil || !read.Version.Equal(casVersion(version+2)) {
					t.Errorf("a plain write left version %v after %d: %v", read.Version, version+1, err)
				}
			})
		}
	}
}

// TestAFirstVersionIsOneAnEarlierReleaseCanCount holds the starting point to the
// bound a mixed deployment needs.
//
// The programs an earlier release sends write a version with Lua's own
// conversion, which keeps fourteen digits, so a first version of 1e14 or more
// would be damaged by the next write such a store makes.
func TestAFirstVersionIsOneAnEarlierReleaseCanCount(t *testing.T) {
	for _, subject := range versionedSubjects() {
		for _, row := range []struct {
			name string
			now  time.Time
		}{
			{"InTheYearItWasWritten", time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)},
			{"InFiveYears", time.Date(2031, 12, 13, 0, 0, 0, 0, time.UTC)},
			{"OnTheDayItCountsFrom", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		} {
			t.Run(subject.name()+"/"+row.name, func(t *testing.T) {
				h := newHarness(t, configAnswers, defaultSettings())
				subject.drive(t, h)
				store := subject.openCAS(t, h)
				h.server.SetTime(row.now)
				if err := store.Set(t.Context(), "first", []byte("v")); err != nil {
					t.Fatal(err)
				}
				revision, found, err := store.(iqkvs.NumericVersion).Revision(t.Context(), "first")
				if err != nil || !found {
					t.Fatalf("found=%v err=%v", found, err)
				}
				if revision < 1 || revision >= 1e14 {
					t.Errorf("the first version is %d", revision)
				}
			})
		}
	}
}

// TestAClockBeforeTheEpochStillGivesAVersion is a server nobody set the time on.
func TestAClockBeforeTheEpochStillGivesAVersion(t *testing.T) {
	for _, subject := range versionedSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			store := subject.openCAS(t, h)
			h.server.SetTime(time.Date(2019, 3, 1, 0, 0, 0, 0, time.UTC))
			if err := store.Set(t.Context(), "early", []byte("v")); err != nil {
				t.Fatal(err)
			}
			read, _, err := store.(iqkvs.VersionedReader).GetVersioned(t.Context(), "early")
			if err != nil {
				t.Fatal(err)
			}
			if swapped, _, err := store.(iqkvs.CompareAndSwapper).CompareAndSwap(
				t.Context(), "early", read.Version, []byte("w"), iqkvs.WriteOptions{}); err != nil || !swapped {
				t.Errorf("the version a write gave is not one a swap accepts: swapped=%v err=%v", swapped, err)
			}
		})
	}
}

// TestASidecarBatchNamesTheCallersPositions holds a batch error to the list the
// caller passed.
//
// The sidecar removes a second key for each of the caller's, in the same
// request list, and a position past the end of the caller's own slice is a
// panic in whatever indexes with it.
func TestASidecarBatchNamesTheCallersPositions(t *testing.T) {
	keys := []string{"a", "b", "c"}
	for _, row := range []struct {
		name    string
		refused []string
		indexes []int
		partial bool
	}{
		{"AVersionKey", []string{companionKey("c")}, []int{2}, true},
		{"AValueAndAnotherKeysVersionKey", []string{"b", companionKey("a")}, []int{0, 1}, true},
		{"BothHalvesOfOneKey", []string{"b", companionKey("b")}, []int{1}, true},
		{"Everything", []string{"a", "b", "c", companionKey("a"), companionKey("b"), companionKey("c")}, []int{0, 1, 2}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			cfg := h.config()
			cfg.MaxKeysPerRequest = 1
			store, err := OpenCAS(t.Context(), cfg, WithCAS(CASSidecar), WithVersioning())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			h.recordAnswering(t, func(peer *server.Peer, cmd string, args []string) bool {
				if cmd != "UNLINK" || !slices.Contains(row.refused, args[0]) {
					return false
				}
				peer.WriteError("OOM command not allowed")
				return true
			})

			err = store.(iqkvs.BatchWriter).DeleteMany(t.Context(), keys)
			var batch *iqkvs.BatchError
			if !errors.As(err, &batch) {
				t.Fatalf("the failure is %v, want a batch error", err)
			}
			if got, want := batch.Indexes, row.indexes; !slices.Equal(got, want) {
				t.Errorf("the failed positions are %v of a batch of %d, want %v", got, len(keys), want)
			}
			if batch.Partial != row.partial {
				t.Errorf("partial is %v, want %v", batch.Partial, row.partial)
			}
			if !strings.Contains(err.Error(), "OOM") {
				t.Errorf("the error lost what the server said: %v", err)
			}
		})
	}
}
