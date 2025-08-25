package generic_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

var (
	descSink  generic.Descriptor
	pointSink point
	routeSink route
	boolSink  bool
)

// The number this package exists to make visible. A store is entitled to
// describe the types it was actually given, not the ones its documentation
// hopes for, and the count is what decides how collection time scales with the
// number of entries.
func TestDescriptorReportsThePointerCountForTheTypesItWasGiven(t *testing.T) {
	cases := []struct {
		name string
		desc generic.Descriptor
		want float64
	}{
		{
			"a pointer-free value under a string key",
			generic.NewReadMostly[string, point](generic.Config[point]{}).Descriptor(),
			1,
		},
		{
			"a pointer-bearing value under a string key",
			generic.NewReadMostly[string, route](generic.Config[route]{}).Descriptor(),
			3,
		},
		{
			"neither traced at all",
			generic.NewBalanced[int64, point](generic.Config[point]{}).Descriptor(),
			0,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.desc.GCPointersPerEntry != c.want {
				t.Errorf("reported %v pointers per entry, want %v: key %s, value %s",
					c.desc.GCPointersPerEntry, c.want, c.desc.Key, c.desc.Value)
			}
			if got := float64(c.desc.Key.Pointers + c.desc.Value.Pointers); got != c.desc.GCPointersPerEntry {
				t.Errorf("the entry costs %v and its two halves cost %v between them",
					c.desc.GCPointersPerEntry, got)
			}
		})
	}
}

// The implementation line is what reaches a log or a test failure, so the field
// a caller has to change has to be in it.
func TestDescriptorNamesTheOffendingField(t *testing.T) {
	s := generic.NewReadMostly[string, route](generic.Config[route]{
		Memory: memory.Config{Name: "routes"},
	})
	t.Cleanup(func() { _ = s.Close() })

	impl := s.Descriptor().Implementation
	for _, want := range []string{"routes", "read-mostly", "copy-on-write", "route.Name", "3 pointers"} {
		if !strings.Contains(impl, want) {
			t.Errorf("the implementation line does not mention %q: %s", want, impl)
		}
	}
}

// The statistics field is about values alone, which is what its documentation
// in the portable package says. A string key must not make it false, or a
// caller reading it learns something other than what they asked.
func TestPointerFreeValuesIsAboutValues(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	st := s.Stats()
	if !st.PointerFreeValues {
		t.Error("a pointer-free value type under a string key was reported as pointer-bearing")
	}
	if st.GCPointersPerEntry != 1 {
		t.Errorf("the entry cost is %v, and the string key alone costs one", st.GCPointersPerEntry)
	}
}

// The option exists so that a store whose entries the collector would trace
// never gets built by accident. It covers the key as well as the value, because
// a pointer-free value under a string key still costs a pointer per entry,
// which is exactly the cost the option is there to prevent.
func TestRequirePointerFreeRefusesWhatItSaysItRefuses(t *testing.T) {
	cases := []struct {
		name string
		open func()
		want string
	}{
		{
			"a pointer-bearing value",
			func() {
				generic.NewReadMostly[int64, route](generic.Config[route]{RequirePointerFree: true})
			},
			"route.Name",
		},
		{
			"a pointer-bearing key",
			func() {
				generic.NewReadMostly[string, point](generic.Config[point]{RequirePointerFree: true})
			},
			"string",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("a store the collector would trace was built anyway")
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, c.want) {
					t.Errorf("the refusal does not name %q: %v", c.want, r)
				}
			}()
			c.open()
		})
	}
}

// And it builds what it should: a store neither half of whose entry is traced.
func TestRequirePointerFreeAcceptsAPointerFreeEntry(t *testing.T) {
	s := generic.NewBalanced[int64, point](generic.Config[point]{RequirePointerFree: true})
	t.Cleanup(func() { _ = s.Close() })

	if d := s.Descriptor(); d.GCPointersPerEntry != 0 {
		t.Errorf("a store that passed the pointer-free requirement reports %v pointers per entry",
			d.GCPointersPerEntry)
	}
	if err := s.Set(1, point{X: 1}); err != nil {
		t.Fatal(err)
	}
}

// The description is built once, at construction. A store that assembled its
// implementation line per call would be inviting a hot path to pay for a
// string, which is the reason this is checked rather than left to habit.
func TestDescriptionCostsNothingToRead(t *testing.T) {
	s := generic.NewReadMostly[string, route](generic.Config[route]{})
	t.Cleanup(func() { _ = s.Close() })

	kvtest.AssertAllocs(t, 0, func() { descSink = s.Descriptor() })
}

// The read path allocates nothing, hit or miss, whatever the value type is. An
// allocation here is a discrete event rather than a measurement, so there is no
// tolerance.
//
// The pointer-bearing case is the one that also proves where the reflection
// happens. The walk of K and V runs once, in the constructor; a store that
// consulted the type per operation could not read a route without allocating.
func TestReadsAllocateNothing(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Set("present", point{X: 1, Y: 2}); err != nil {
		t.Fatal(err)
	}
	t.Run("hit", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { pointSink, boolSink = s.Get("present") })
	})
	t.Run("miss", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { pointSink, boolSink = s.Get("absent") })
	})

	r := generic.NewBalanced[string, route](generic.Config[route]{})
	t.Cleanup(func() { _ = r.Close() })
	if err := r.Set("present", route{Name: "a", Hops: []string{"one"}}); err != nil {
		t.Fatal(err)
	}
	t.Run("a pointer-bearing value", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { routeSink, boolSink = r.Get("present") })
	})
}

// Stats reports the physical count and Len the visible one. Both are wired to
// something rather than left at zero, which is the failure a store with a new
// counter usually has.
func TestStatsCountWhatHappened(t *testing.T) {
	bothEngines(t, generic.Config[point]{Memory: memory.Config{Stats: memory.StatsExact}},
		func(t *testing.T, s store[point]) {
			for i := range 10 {
				if err := s.Set("k"+string(rune('a'+i)), point{X: int64(i)}); err != nil {
					t.Fatal(err)
				}
			}
			s.Get("ka")
			s.Get("nothing")
			s.Delete("kb")

			st := s.Stats()
			switch {
			case !st.ReadAccounting:
				t.Error("read accounting was asked for and not reported")
			case st.Sets != 10:
				t.Errorf("Sets is %d, want 10", st.Sets)
			case st.Deletes != 1:
				t.Errorf("Deletes is %d, want 1", st.Deletes)
			case st.Gets != 2 || st.Hits != 1 || st.Misses != 1:
				t.Errorf("reads counted as %d gets, %d hits, %d misses", st.Gets, st.Hits, st.Misses)
			case st.Entries != 9:
				t.Errorf("Entries is %d, want 9", st.Entries)
			}
			if s.Len() != 9 {
				t.Errorf("Len is %d, want 9", s.Len())
			}
		})
}

// Read accounting is off unless asked for, because counting a read means
// writing to shared memory on the path that exists not to.
func TestReadAccountingIsOffByDefault(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	s.Get("absent")
	st := s.Stats()
	if st.ReadAccounting || st.Gets != 0 {
		t.Errorf("reads were counted without being asked for: %+v", iqkvs.Stats{
			ReadAccounting: st.ReadAccounting, Gets: st.Gets,
		})
	}
}

// A descriptor is a report about a store, and a report its holder can edit is
// not one.
//
// The defect: the description is built once and kept on the store, and
// Descriptor returned the struct by value, so the notes' slice header was
// copied and the array behind it was not. A caller who assigned to their own
// copy changed what the store told every later caller for the rest of its life.
// The byte front end never had it, because it builds its notes and its support
// map on every call.
//
// The strategy is named because it is the one thing that gives this descriptor
// a note to write to, and tampering with an empty slice would prove nothing.
// Everything else is the default.
func TestADescriptorIsAReportItsHolderCannotWriteBackTo(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{
		Expiration: memory.ExpirationConfig{Sweeper: "lazy"},
	}}
	rm := generic.NewReadMostly[string, int](cfg)
	t.Cleanup(func() { _ = rm.Close() })
	bal := generic.NewBalanced[string, int](cfg)
	t.Cleanup(func() { _ = bal.Close() })

	cases := []struct {
		name string
		desc func() generic.Descriptor
	}{
		{"read-mostly", rm.Descriptor},
		{"balanced", bal.Descriptor},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := c.desc()
			if len(d.Notes) == 0 {
				t.Fatal("the store has nothing to say, so writing to its notes proves nothing")
			}
			was := d.Notes[0]
			d.Notes[0] = "what a caller put there"

			if got := c.desc().Notes[0]; got != was {
				t.Errorf("a caller who wrote to their own copy changed what the store reports: "+
					"it now says %q", got)
			}
		})
	}
}

// And the same shape cannot arrive in a field nobody remembers this about.
//
// Every field of a descriptor is a value, so a caller who takes one takes their
// own, and the notes are the single exception the store copies out by hand. A
// slice or a map added here would be shared with every holder exactly as the
// notes once were, and it would be shared silently. This fails when one arrives
// rather than when somebody notices.
func TestNothingInADescriptorIsSharedButTheNotesItCopies(t *testing.T) {
	shared := referenceFields(reflect.TypeFor[generic.Descriptor](), "Descriptor")
	want := []string{"Descriptor.Notes"}

	if !slices.Equal(shared, want) {
		t.Errorf("a descriptor shares %v with everyone holding a copy, and the only field that "+
			"may is %v: give the new one the treatment Descriptor gives the notes", shared, want)
	}
}

// referenceFields returns the path to every part of t that a copy of a t would
// share with the original rather than own.
func referenceFields(t reflect.Type, path string) []string {
	switch t.Kind() {
	case reflect.Slice, reflect.Map, reflect.Pointer, reflect.Chan, reflect.Func,
		reflect.Interface, reflect.UnsafePointer:
		return []string{path}
	case reflect.Array:
		return referenceFields(t.Elem(), path+"[]")
	case reflect.Struct:
		var found []string
		for f := range goutil.Fields(t) {
			found = append(found, referenceFields(f.Type, path+"."+f.Name)...)
		}
		return found
	default:
		return nil
	}
}

// A removal counts what the caller could see, not what was physically there.
//
// The two answers differ on exactly one entry: one whose deadline has passed
// and which no sweep has reached. Its slot is really occupied and every
// operation says the key is not there. Delete on such a key therefore removes
// nothing anybody could observe, and Take on it returns absent to the caller's
// face, so counting either as a delete tells a caller their key set is turning
// over when what is really behind is the sweeper. The slot is still given back,
// because the slot really was taken, and the store reports that through
// Entries.
//
// The byte front end has always counted this from what could be seen. This is
// the generic one being held to the same answer, because a caller comparing the
// two counters was comparing two different questions.
//
// The clock is injected and exact so that an entry expires at the instant this
// says and not when the machine gets to it, and the interval is an hour so that
// no background pass reclaims the slot before the removal reaches it, which
// would make the two views agree by accident. Everything else is the default.
func TestARemovalCountsWhatTheCallerCouldSee(t *testing.T) {
	c := kvtest.NewClock()
	cfg := exact[int](c)
	cfg.Memory.Expiration.SweepInterval = time.Hour

	bothEngines(t, cfg, func(t *testing.T, s store[int]) {
		for _, key := range []string{"deleted", "taken"} {
			if err := s.SetTTL(key, 1, time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		c.Advance(time.Hour)

		if _, ok := s.Get("deleted"); ok {
			t.Fatal("an expired entry was visible, so this proves nothing about the two views")
		}
		if got := s.Stats().Entries; got != 2 {
			t.Fatalf("the store holds %d slots and was given two, so nothing invisible is left "+
				"for the removals to disagree about", got)
		}

		s.Delete("deleted")
		if v, ok := s.Take("taken"); ok {
			t.Errorf("Take reported an expired entry present and returned %d", v)
		}

		if got := s.Stats().Deletes; got != 0 {
			t.Errorf("removing two entries no operation could see was counted as %d deletes, so a "+
				"caller reading the counter sees a turnover that never happened", got)
		}
		if got := s.Stats().Entries; got != 0 {
			t.Errorf("%d slots are still counted after both were removed, so the physical count "+
				"has been made to follow the visible one", got)
		}

		// And the counter still counts a removal that did remove something, so
		// that the assertion above cannot be kept by a counter nothing touches.
		if err := s.Set("live", 1); err != nil {
			t.Fatal(err)
		}
		s.Delete("live")
		if got := s.Stats().Deletes; got != 1 {
			t.Errorf("deleting a key that was there was counted as %d deletes", got)
		}
	})
}
