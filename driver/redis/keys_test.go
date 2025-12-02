package redis

import (
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestCRC16IsTheXmodemCheckValue pins the checksum against a value that does
// not come from this repository.
//
// A hash tested only against itself is a hash that agrees with whatever it
// happens to compute. 0x31C3 over the digits one to nine is the published check
// value of CRC-16/XMODEM, which is the function the Redis cluster design
// names, so a mistake in the polynomial or in the bit order fails here rather
// than in a cluster nobody can run in this checkpoint.
func TestCRC16IsTheXmodemCheckValue(t *testing.T) {
	if got := crc16("123456789"); got != 0x31C3 {
		t.Errorf("crc16 of the check string is %#04x, want 0x31c3", got)
	}
	if got := crc16(""); got != 0 {
		t.Errorf("crc16 of the empty string is %#04x, want 0", got)
	}
}

// TestSlotFollowsTheHashTagRule pins the slot function against the examples the
// cluster design gives.
//
// The rule is what lets a caller put two keys in one slot deliberately, which
// is the only way to use an indivisible batch in a cluster, and every one of
// these examples is a case that a simpler reading of the rule gets wrong.
func TestSlotFollowsTheHashTagRule(t *testing.T) {
	sameAs := func(t *testing.T, key, tag string) {
		t.Helper()
		if slotOf(key) != slotOf(tag) {
			t.Errorf("%q hashes to slot %d and %q to %d; they should be the same",
				key, slotOf(key), tag, slotOf(tag))
		}
	}
	differentFrom := func(t *testing.T, key, tag string) {
		t.Helper()
		if slotOf(key) == slotOf(tag) {
			t.Errorf("%q and %q both hash to slot %d", key, tag, slotOf(key))
		}
	}

	t.Run("TheTagIsWhatIsHashed", func(t *testing.T) {
		sameAs(t, "{user1000}.following", "user1000")
		sameAs(t, "{user1000}.followers", "user1000")
		sameAs(t, "{user1000}.following", "{user1000}.followers")
	})

	t.Run("OnlyTheFirstTagCounts", func(t *testing.T) {
		sameAs(t, "foo{bar}{zap}", "bar")
		// The tag runs from the first brace to the next closing one, so this
		// one is "{bar" and not "bar".
		sameAs(t, "foo{{bar}}", "{bar")
	})

	t.Run("AnEmptyTagIsNotATag", func(t *testing.T) {
		// The whole key is hashed, so two keys with an empty tag do not share
		// a slot merely for having one.
		differentFrom(t, "foo{}{bar}", "bar")
		differentFrom(t, "{}", "")
	})

	t.Run("AnUnclosedTagIsNotATag", func(t *testing.T) {
		differentFrom(t, "foo{bar", "bar")
	})

	t.Run("EverySlotIsInRange", func(t *testing.T) {
		for _, key := range []string{"", "a", "foo", "{}", "{a}b", "\x00\xff", "a{b}c{d}e"} {
			if slot := slotOf(key); slot >= hashSlots {
				t.Errorf("%q hashes to slot %d, which is outside the %d the cluster has", key, slot, hashSlots)
			}
		}
	})
}

// TestSameSlot checks the predicate an indivisible batch is gated on.
func TestSameSlot(t *testing.T) {
	for _, row := range []struct {
		name string
		keys []string
		want bool
	}{
		{"Empty", nil, true},
		{"One", []string{"anything"}, true},
		{"SharedTag", []string{"{o}a", "{o}b", "{o}c"}, true},
		{"NoTag", []string{"a", "b"}, false},
		{"OneTaggedOneNot", []string{"{o}a", "b"}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := sameSlot(row.keys); got != row.want {
				t.Errorf("sameSlot(%q) = %v, want %v", row.keys, got, row.want)
			}
		})
	}
}

// TestGlobEscape checks the transformation every prefix scan passes through.
//
// MATCH takes a glob and a caller's prefix is a literal. The two cases that
// matter are not formatting: an unescaped "*" in a prefix enumerates far more
// than the caller asked for, and an unescaped "[" matches nothing at all, which
// reads as an empty namespace rather than as a mistake.
func TestGlobEscape(t *testing.T) {
	for _, row := range []struct {
		literal string
		want    string
	}{
		{"plain", "plain"},
		{"user:1000:", "user:1000:"},
		{"star*", `star\*`},
		{"any?", `any\?`},
		{"class[a-z]", `class\[a-z\]`},
		{`back\slash`, `back\\slash`},
		{"", ""},
	} {
		t.Run(row.literal, func(t *testing.T) {
			if got := globEscape(row.literal); got != row.want {
				t.Errorf("globEscape(%q) = %q, want %q", row.literal, got, row.want)
			}
			if got, want := matchPattern(row.literal), row.want+"*"; got != want {
				t.Errorf("matchPattern(%q) = %q, want %q", row.literal, got, want)
			}
		})
	}
}

// TestPrefixWithGlobCharactersEnumeratesOnlyItsOwnKeys is the same rule end to
// end, against a server.
//
// The table above says what the escaping produces; this says what the server
// does with it, which is the half a table cannot decide.
func TestPrefixWithGlobCharactersEnumeratesOnlyItsOwnKeys(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	for _, key := range []string{"a*b:1", "axb:1", "ayb:1", "a?b:1", "a[c]d:1", "acd:1"} {
		if err := store.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}

	for _, row := range []struct {
		prefix string
		want   []string
	}{
		{"a*", []string{"a*b:1"}},
		{"a?", []string{"a?b:1"}},
		{"a[c]", []string{"a[c]d:1"}},
	} {
		t.Run(row.prefix, func(t *testing.T) {
			var got []string
			for key, err := range store.Keys(ctx, iqkvsScanPrefix(row.prefix)) {
				if err != nil {
					t.Fatalf("scanning: %v", err)
				}
				got = append(got, key)
			}
			if len(got) != len(row.want) {
				t.Fatalf("the prefix %q enumerated %v, want %v", row.prefix, got, row.want)
			}
			for i, key := range got {
				if key != row.want[i] {
					t.Errorf("the prefix %q enumerated %v, want %v", row.prefix, got, row.want)
					break
				}
				_ = i
			}
		})
	}
}

// iqkvsScanPrefix is a bounded scan of one prefix, which is what every
// enumeration in these tests wants.
func iqkvsScanPrefix(prefix string) iqkvs.ScanOptions {
	return iqkvs.ScanOptions{Prefix: prefix, Limit: 100}
}
