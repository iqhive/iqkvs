package rediswire_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/rediswire"
)

// FuzzRedis_SlotGrouping drives the arithmetic a cluster batch depends on.
//
// Two things have to hold for every key anybody can write. A batch has to be
// grouped so that each group reaches one node and every key is in exactly one
// group, because a group that spans two slots reaches neither and a key in two
// groups is written twice. And the version key candidates (b), (c) and (d) keep
// has to land in its value's slot, because a program that reads both reaches
// one node.
//
// Keeping this target with the shared arithmetic gives each adapter the same
// routing checks without duplicating slot rules.
func FuzzRedis_SlotGrouping(f *testing.F) {
	f.Add("a\nb\nc", 2)
	f.Add("{tag}one\n{tag}two\nthree", 2)
	f.Add("", 1)
	f.Add("{}empty\n{unclosed\nplain", 3)
	f.Add("\x00\xff\n\x00\xff\nrepeated", 1)
	f.Add("{a{b}c}nested\n{a{b}c}other", 4)

	f.Fuzz(func(t *testing.T, joined string, perRequest int) {
		if perRequest < 1 || perRequest > 64 {
			t.Skip()
		}
		keys := strings.Split(joined, "\n")

		groups := rediswire.GroupBySlot(keys, true, perRequest)
		seen := make([]bool, len(keys))
		for _, group := range groups {
			if len(group) > perRequest {
				t.Errorf("a group carries %d keys and a request carries %d", len(group), perRequest)
			}
			if len(group) == 0 {
				t.Error("an empty group would be a command with no keys")
				continue
			}
			slot := rediswire.SlotOf(keys[group[0]])
			for _, at := range group {
				if seen[at] {
					t.Errorf("position %d is in two groups, so its key would be written twice", at)
				}
				seen[at] = true
				if got := rediswire.SlotOf(keys[at]); got != slot {
					t.Errorf("a group spans slots %d and %d, so the command reaches neither node", slot, got)
				}
			}
			if !slices.IsSorted(group) {
				t.Errorf("a group is out of order: %v", group)
			}
		}
		for at, found := range seen {
			if !found {
				t.Errorf("position %d is in no group, so its key would be dropped from the batch", at)
			}
		}

		for _, key := range keys {
			companion := rediswire.CompanionKey(key)
			if rediswire.SlotOf(companion) != rediswire.SlotOf(key) && rediswire.CompanionInSlot(key) {
				t.Errorf("the version key for %q is in another slot and the rule believes it is not", key)
			}
			if !rediswire.CompanionInSlot(key) && rediswire.SlotOf(companion) == rediswire.SlotOf(key) {
				t.Errorf("the version key for %q is in the same slot and the rule refuses it", key)
			}
			if companion == key {
				t.Errorf("the version key for %q is the key itself", key)
			}
			if !rediswire.IsCompanionKey(companion) {
				t.Errorf("the version key for %q is not recognised as one, so an enumeration would yield it", key)
			}
			if strings.HasSuffix(companion, key) && len(companion) <= len(key) {
				t.Errorf("the version key for %q does not carry the key, so two keys could share one", key)
			}
		}
	})
}

// TestCompanionKeysAreDistinct is the property the fuzz target cannot state:
// two different keys never share a version key.
//
// A shared one would make two values one version, so a swap on either would
// appear to have been performed on the other.
func TestCompanionKeysAreDistinct(t *testing.T) {
	keys := []string{"a", "b", "{t}a", "{t}b", "", "a{t}", "\x00", strconv.Itoa(0)}
	seen := map[string]string{}
	for _, key := range keys {
		companion := rediswire.CompanionKey(key)
		if other, clash := seen[companion]; clash {
			t.Errorf("%q and %q share the version key %q", key, other, companion)
		}
		seen[companion] = key
	}
}

// TestTheSlotsAreTheOnesTheClusterPublishes pins the arithmetic to values a
// reader can check against the cluster design rather than against this
// implementation.
//
// A cyclic redundancy check written from a description is the kind of code that
// is self-consistently wrong: both drivers would agree with each other and
// neither would agree with the server, so the batch a driver believed was one
// slot would be refused as a cross-slot command. These are the values the
// design's own examples carry.
func TestTheSlotsAreTheOnesTheClusterPublishes(t *testing.T) {
	for _, c := range []struct {
		key  string
		slot uint16
	}{
		{"", 0},
		{"123456789", 12739},
		{"foo", 12182},
		{"bar", 5061},
		{"{user1000}.following", rediswire.SlotOf("user1000")},
		{"foo{}{bar}", rediswire.CRC16("foo{}{bar}") % rediswire.HashSlots},
		{"foo{{bar}}zap", rediswire.SlotOf("{bar")},
		{"foo{bar}{zap}", rediswire.SlotOf("bar")},
	} {
		if got := rediswire.SlotOf(c.key); got != c.slot {
			t.Errorf("%q hashes to slot %d rather than %d", c.key, got, c.slot)
		}
	}
}

// TestGroupingOutsideAClusterIsOnlyTheSplit decides that a single server is not
// charged for the slot arithmetic.
//
// One server owns every key, so grouping by slot there would turn one MGET into
// as many requests as there are distinct keys, which is the round trips the
// batch exists to avoid.
func TestGroupingOutsideAClusterIsOnlyTheSplit(t *testing.T) {
	keys := []string{"a", "b", "c", "d", "e"}
	groups := rediswire.GroupBySlot(keys, false, 2)
	if len(groups) != 3 {
		t.Fatalf("five keys at two per request became %d requests rather than three", len(groups))
	}
	at := 0
	for _, group := range groups {
		for _, position := range group {
			if position != at {
				t.Fatalf("the order of the batch changed: position %d came back at %d", at, position)
			}
			at++
		}
	}
}
