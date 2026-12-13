package redisdrivers

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// Cross-read tests can pass while adapters carry independent encoders that
// currently agree. Import checks prevent that duplication from hiding behind
// matching outputs, so a format change continues to reach both adapters.
func TestTheSharedFormatsAreReachedByBothModules(t *testing.T) {
	t.Run("TheSlotDecidesWhatEachDriverRefuses", theSlotDecidesWhatEachDriverRefuses)
	t.Run("TheSlotDecidesWhatEachDriverSends", theSlotDecidesWhatEachDriverSends)
	t.Run("ThePatternOnTheWireIsTheSharedEscaping", thePatternOnTheWireIsTheSharedEscaping)
	t.Run("TheEnvelopeAndThePrograms", theEnvelopeAndThePrograms)
}

// slotCase is one pair of keys, and what the shared arithmetic says about
// whether they travel together.
//
// A pair rather than a single key, because what one process can observe of a
// slot is which keys share one: the batch a driver refuses as cross-slot and
// the partition one batch is cut into. The slot number itself is invisible here
// and the paragraph on [TestTheSharedFormatsAreReachedByBothModules] says so.
type slotCase struct {
	// Name is what the failure and the subtest are reported under.
	Name string
	// Keys are the two keys, which a driver either sends in one command or does
	// not.
	Keys []string
	// Why is what this pair decides that the others do not, which is the reason
	// it is in the set at all.
	Why string
	// Together is the shared arithmetic's answer, computed rather than written
	// down: the shared package is the oracle here and each driver is the
	// subject, so a pair whose answer was written by hand would be deciding
	// something about the oracle instead.
	Together bool
}

// slotRule is one slot function a driver might plausibly carry of its own, and
// the reason somebody would write it.
//
// The list exists because a case set is worth exactly the rules it can tell
// apart, and twice now a reader has written a rule the set could not see. The
// rules here are computed over the same case set the drivers are held to, and a
// rule that agrees with the shared arithmetic on every pair fails the set rather
// than passing quietly.
type slotRule struct {
	// Name is what a failure calls the rule.
	Name string
	// Why is what would make somebody write it, because a wrong rule nobody
	// would write is a rule the case set need not carry the weight of.
	Why string
	// Slot is the rule itself.
	Slot func(key string) uint16
}

// wrongSlotRules are the slot functions this case set must be able to tell from
// the shared one.
//
// Four of them are the routes a reader actually took. The first two are the
// first round: a slot taken from the key's length, and a slot that hashes the
// key whole and so ignores the hash tag a caller put there on purpose. The
// third and fourth are the second round: the same hash over the same tag,
// divided by one slot fewer or one more, which relabels slots without regrouping
// most keys. The fifth, sixth and seventh are the third round, and they are the
// ones about where the tag is: a rule that takes the last brace pair rather than
// the first, one that takes an empty pair as the tag rather than hashing the key
// whole, and one that runs from the first brace to the last closing brace. Every
// key in the case set of the time carried at most one hash tag, so none of those
// three changed a single answer and a driver carrying any of them printed ok.
//
// The last two are the fourth round, and they are about the shapes a rule stops
// short of rather than about where the tag is. One hashes what follows an
// opening brace that is never closed; the other walks past an empty pair to the
// first non-empty one. Both agree with the shared arithmetic on every pair the
// third round left behind, because no key in that set carried a brace without a
// partner and none carried an empty pair standing in front of a real one, so a
// driver carrying either printed ok again.
//
// It is a function rather than a variable because a package-level slice is
// package-level state.
func wrongSlotRules() []slotRule {
	return []slotRule{
		{
			Name: "the key's length",
			Why:  "the cheapest thing that looks like a hash, and the first thing somebody writes when they mean to come back to it",
			Slot: func(key string) uint16 { return uint16(len(key)) % rediswire.HashSlots },
		},
		{
			Name: "the key hashed whole",
			Why:  "the rule for a key with no hash tag, applied to every key, which is what a driver that never implemented the tag would do",
			Slot: func(key string) uint16 { return rediswire.CRC16(key) % rediswire.HashSlots },
		},
		{
			Name: "the same tag divided by one slot fewer",
			Why:  "an off-by-one in the number of slots, which is the one number in the arithmetic a person has to remember rather than derive",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(firstBracePair, key)) % (rediswire.HashSlots - 1)
			},
		},
		{
			Name: "the same tag divided by one slot more",
			Why:  "the same off-by-one the other way, which a reader who counted the slots inclusively would write",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(firstBracePair, key)) % (rediswire.HashSlots + 1)
			},
		},
		{
			Name: "the last brace pair rather than the first",
			Why:  "a search for the closing brace from the end of the key, which reads as the natural way to find a suffix and is wrong for a key carrying two tags",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(lastBracePair, key)) % rediswire.HashSlots
			},
		},
		{
			Name: "an empty brace pair taken as the tag",
			Why:  "the rule written without its exception, which puts every key containing an empty pair into the slot the empty string hashes to",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(emptyPairCounts, key)) % rediswire.HashSlots
			},
		},
		{
			Name: "the first brace to the last closing brace",
			Why:  "a first index and a last index, which is what somebody writes when they take the widest run between braces rather than the first one",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(widestBraceRun, key)) % rediswire.HashSlots
			},
		},
		{
			Name: "an unclosed brace hashing what follows it",
			Why:  "the rule read as find the brace and take the rest of the key, which is what somebody writes when the closing brace is a separator they never considered a key might be missing",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(unclosedHashesTheRest, key)) % rediswire.HashSlots
			},
		},
		{
			Name: "the first non-empty brace pair",
			Why:  "the exception for an empty pair written as a search rather than as a refusal, which reads as the more helpful of the two and puts a key whose first pair is empty with the keys its second pair names",
			Slot: func(key string) uint16 {
				return rediswire.CRC16(hashTagUnder(firstNonEmptyPair, key)) % rediswire.HashSlots
			},
		},
	}
}

// The tag extractions the wrong rules are built from, named so that a failure
// says which one it is rather than printing a closure.
const (
	firstBracePair        = "first"
	lastBracePair         = "last"
	emptyPairCounts       = "empty"
	widestBraceRun        = "widest"
	unclosedHashesTheRest = "unclosed"
	firstNonEmptyPair     = "nonempty"
)

// hashTagUnder returns what a key would hash on under one of the wrong
// extractions.
//
// They are written here rather than taken from anywhere, because the point is
// that they are what somebody else would write. The shared package's own rule
// is not among them: it is the oracle, and a rule identical to it could never be
// told apart from it.
func hashTagUnder(rule, key string) string {
	switch rule {
	case lastBracePair:
		open := strings.LastIndex(key, "{")
		if open < 0 {
			return key
		}
		shut := strings.Index(key[open:], "}")
		if shut < 0 {
			return key
		}
		return key[open+1 : open+shut]
	case emptyPairCounts:
		_, rest, tagged := strings.Cut(key, "{")
		if !tagged {
			return key
		}
		tag, _, closed := strings.Cut(rest, "}")
		if !closed {
			return key
		}
		return tag
	case widestBraceRun:
		open := strings.Index(key, "{")
		shut := strings.LastIndex(key, "}")
		if open < 0 || shut < open {
			return key
		}
		if tag := key[open+1 : shut]; tag != "" {
			return tag
		}
		return key
	case unclosedHashesTheRest:
		_, rest, tagged := strings.Cut(key, "{")
		if !tagged {
			return key
		}
		tag, _, closed := strings.Cut(rest, "}")
		if !closed {
			// The one departure from the shared rule: what follows the brace
			// rather than the whole key. Everything else here answers as the
			// shared rule does, which is what made it invisible.
			return rest
		}
		if tag == "" {
			return key
		}
		return tag
	case firstNonEmptyPair:
		rest := key
		for {
			_, after, tagged := strings.Cut(rest, "{")
			if !tagged {
				return key
			}
			tag, tail, closed := strings.Cut(after, "}")
			if !closed {
				return key
			}
			if tag != "" {
				return tag
			}
			// The empty pair is stepped over rather than refused, which is the
			// whole of the difference and shows only on a key that has a real
			// pair behind an empty one.
			rest = tail
		}
	default:
		return rediswire.HashTag(key)
	}
}

// slotCases returns the pairs the two slot observations are made over, and
// refuses to return a set that cannot tell the wrong rules apart.
//
// The set is chosen rather than sampled, and each pair is here for something the
// others cannot see.
//
// The first is two keys of one length in two slots and the second is two keys of
// different lengths that a hash tag puts in one, so any function of the key's
// length alone gets both backwards and any function that ignores the hash tag
// gets the second one backwards.
//
// The third is about the divisor. Two keys with different hashes can still share
// a slot, because a slot is the hash divided by the number of slots there are,
// and these two share one for that reason and no other: divide the same hash by
// one slot fewer or one more and they come apart. A driver that got the divisor
// wrong would agree about every pair chosen for any other reason, since a wrong
// divisor mostly relabels slots rather than regrouping keys.
//
// The next three are about where the tag is. A key carrying two hash tags hashes
// on the first, so "{a}{b}" travels with "{a}zzz" and not with "{b}zzz"; a driver
// taking the last pair has both of those backwards. A key whose only pair is
// empty is hashed whole rather than on nothing, so "{}x" and "{}y" are in two
// slots; a driver that took the empty pair as the tag would put every such key
// in one. None of this was observable while every key in the set carried at most
// one tag.
//
// The last two are the shapes that set still stopped short of, and a reader
// found each of them by writing a rule the set could not see. A brace with no
// closing partner is not a tag, so "{user" is hashed whole and is not in the slot
// of "user"; a rule that took what follows the brace puts the two together. A
// key whose first pair is empty is hashed whole even when a later pair is not,
// so "{}{ab}x" is not in the slot of "{ab}y"; a rule that walked past the empty
// pair puts those two together. Each pair here is the only one in the set that
// separates its rule, which is what the guard below reports when a pair is
// removed.
func slotCases(tb testing.TB) []slotCase {
	tb.Helper()

	cases := []slotCase{
		{
			Name: "TwoPlainKeys",
			Keys: []string{"one", "two"},
			Why:  "two keys of one length in two slots, which a slot taken from the length would put together",
		},
		{
			Name: "OneHashTag",
			Keys: []string{"{pair}a", "{pair}longer"},
			Why:  "two keys of different lengths that a hash tag puts in one slot, which a slot that ignored the tag would separate",
		},
		{
			Name: "OneSlotApart",
			Keys: []string{"token/list", "key/list"},
			Why:  "two keys whose hashes differ and which this many slots alone brings together, which is what makes the divisor visible",
		},
		{
			Name: "TheFirstOfTwoTags",
			Keys: []string{"{a}{b}", "{a}zzz"},
			Why:  "a key carrying two tags travels with the first of them, which a rule reading the last pair has backwards",
		},
		{
			Name: "TheSecondOfTwoTags",
			Keys: []string{"{a}{b}", "{b}zzz"},
			Why:  "a key carrying two tags does not travel with the second of them, which is the other half of the same rule and fails the other way",
		},
		{
			Name: "AnEmptyTag",
			Keys: []string{"{}x", "{}y"},
			Why:  "an empty pair is not a tag, so these are hashed whole and are in two slots rather than both in the slot of the empty string",
		},
		{
			Name: "AnUnclosedBrace",
			Keys: []string{"{user", "user"},
			Why:  "a brace with no closing partner is not a tag, so the key is hashed whole and does not travel with what follows the brace, which a rule taking the rest of the key has backwards",
		},
		{
			Name: "AnEmptyPairBeforeATag",
			Keys: []string{"{}{ab}x", "{ab}y"},
			Why:  "the rule stops at the first pair even when it is empty, so a key whose second pair is a real tag is still hashed whole and does not travel with the keys that tag names",
		},
	}
	for at := range cases {
		cases[at].Together = rediswire.SameSlot(cases[at].Keys)
	}

	// Three pairs need a property the rules below cannot check for themselves,
	// because a rule is told apart by a disagreement and these are about why
	// the disagreement happens. They are found by name rather than by position,
	// so that a pair added at the front of the list does not quietly move the
	// check onto some other pair.
	spread := caseNamed(tb, cases, "TwoPlainKeys")
	if len(spread.Keys[0]) != len(spread.Keys[1]) {
		tb.Fatalf("%v are of different lengths, so a slot taken from the length would agree with the shared one about them", spread.Keys)
	}
	tagged := caseNamed(tb, cases, "OneHashTag")
	if len(tagged.Keys[0]) == len(tagged.Keys[1]) {
		tb.Fatalf("%v are of one length, so a slot taken from the length would agree with the shared one about them", tagged.Keys)
	}
	colliding := caseNamed(tb, cases, "OneSlotApart")
	if rediswire.CRC16(colliding.Keys[0]) == rediswire.CRC16(colliding.Keys[1]) {
		tb.Fatalf("%v hash to one value, so they would share a slot however many slots there were and the pair decides nothing about the divisor", colliding.Keys)
	}

	// And the set as a whole has to disagree with every rule somebody would
	// plausibly write, or a driver carrying that rule passes both observations.
	for _, rule := range wrongSlotRules() {
		disagrees := false
		for _, c := range cases {
			if (rule.Slot(c.Keys[0]) == rule.Slot(c.Keys[1])) != c.Together {
				disagrees = true
				break
			}
		}
		if !disagrees {
			tb.Fatalf("no pair in this set tells the shared arithmetic from a slot taken as %s, which is a rule somebody writes because %s.\n"+
				"Every observation below would pass against a driver carrying it, so the set needs a pair the two rules answer differently.", rule.Name, rule.Why)
		}
	}
	return cases
}

// caseNamed returns one pair of the set by name.
//
// By name rather than by index, because a check written against a position is a
// check that follows whatever ends up in that position.
func caseNamed(tb testing.TB, cases []slotCase, name string) slotCase {
	tb.Helper()
	for _, c := range cases {
		if c.Name == name {
			return c
		}
	}
	tb.Fatalf("the case set has no pair named %s, and something is written to depend on what it decides", name)
	return slotCase{}
}

// slotCaseKeys returns every key in the set, in order, with the duplicates a
// pair shares removed, and one key belonging to no pair.
//
// The extra key is there so that the partition below has a group of one in it:
// a grouping in which every group has two keys would be produced by a driver
// that paired keys by any rule at all.
func slotCaseKeys(cases []slotCase) []string {
	var keys []string
	for _, c := range cases {
		for _, key := range c.Keys {
			if !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}
	return append(keys, "three")
}

// theSlotDecidesWhatEachDriverRefuses is the first observation, and it is a
// refusal rather than a command.
//
// A cluster commits a command within one hash slot, so an indivisible batch
// over two slots is refused before anything is built. The refusal is the
// driver's own answer to the shared arithmetic: it must refuse exactly the
// batches the shared package calls cross-slot and accept exactly the ones it
// does not, and a driver reading a slot from anywhere else answers one of them
// wrongly.
func theSlotDecidesWhatEachDriverRefuses(t *testing.T) {
	cases := slotCases(t)

	for _, driver := range driverNames() {
		t.Run(driver, func(t *testing.T) {
			h := newHarness(t)
			store := h.openCluster(t, driver, "slots")
			batch, ok := store.(iqkvs.AtomicBatcher)
			if !ok {
				t.Fatal("the driver has no indivisible batch, so the slot rule reaches nothing here")
			}

			for _, c := range cases {
				t.Run(c.Name, func(t *testing.T) {
					err := batch.AtomicDeleteMany(t.Context(), c.Keys)
					refused := errors.Is(err, iqkvs.ErrInvalidArgument)
					switch {
					case c.Together && refused:
						t.Errorf("an indivisible batch over %v was refused as cross-slot: %v.\nThe shared arithmetic puts both in slot %d, because %s.",
							c.Keys, err, rediswire.SlotOf(c.Keys[0]), c.Why)
					case !c.Together && !refused:
						t.Errorf("an indivisible batch over %v was answered with %v rather than refused.\nThe shared arithmetic puts those keys in slots %d and %d, a cluster commits a command within one slot, and %s.",
							c.Keys, err, rediswire.SlotOf(c.Keys[0]), rediswire.SlotOf(c.Keys[1]), c.Why)
					}
				})
			}
		})
	}
}

// theSlotDecidesWhatEachDriverSends is the second observation, and it is what
// arrived rather than what was refused.
//
// Grouping is invisible from the caller's side: two MGETs and one MGET return
// the same values in the same order. It is visible in the server's record, and
// what it decides is how many requests one call becomes and which node each of
// them reaches, which is why the arithmetic is a wire format rather than an
// implementation detail. The expected grouping is the shared package's, so a
// driver that grouped by anything else sends a different conversation for one
// call.
func theSlotDecidesWhatEachDriverSends(t *testing.T) {
	cases := slotCases(t)
	keys := slotCaseKeys(cases)

	want := joinedGroups(keys, rediswire.GroupBySlot(keys, true, len(keys)))
	if len(want) < 2 {
		t.Fatalf("the shared arithmetic puts %v in one group, so a driver that sent one command would pass", keys)
	}
	if !slices.ContainsFunc(want, func(g string) bool { return strings.Contains(g, " ") }) {
		t.Fatalf("the shared arithmetic gives every key a group of its own for %v, so a driver that never grouped would pass", keys)
	}
	// Every pair's answer has to be visible in the partition as well as in the
	// refusal, or half the case set decides nothing here.
	for _, c := range cases {
		if together := inOneGroup(want, c.Keys); together != c.Together {
			t.Fatalf("the shared arithmetic sends %v in one command=%v and calls them one slot=%v, so the expectation below cannot see what this pair is for, which is that %s",
				c.Keys, together, c.Together, c.Why)
		}
	}

	for _, driver := range driverNames() {
		t.Run(driver, func(t *testing.T) {
			h := newHarness(t)
			store := h.openCluster(t, driver, "grouping")
			reads, ok := store.(iqkvs.BatchReader)
			if !ok {
				t.Fatal("the driver has no batch read, so the grouping reaches nothing here")
			}

			rec := h.record(t)
			if _, err := reads.GetMany(t.Context(), keys, nil); err != nil {
				t.Fatalf("reading %d keys: %v", len(keys), err)
			}

			sent := rec.withName("MGET")
			got := make([]string, 0, len(sent))
			for _, args := range sent {
				got = append(got, strings.Join(args, " "))
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("the driver sent %d command(s) for one batch:\n%s\nThe shared arithmetic groups those keys into %d:\n%s\n"+
					"A command whose keys are on two nodes reaches neither, so the grouping is the shared one or it is a different conversation.",
					len(got), quotedGroups(got), len(want), quotedGroups(want))
			}
		})
	}
}

// inOneGroup reports whether a rendered partition puts both keys in one
// command.
func inOneGroup(groups, keys []string) bool {
	for _, group := range groups {
		named := strings.Fields(group)
		if slices.Contains(named, keys[0]) && slices.Contains(named, keys[1]) {
			return true
		}
	}
	return false
}

// quotedGroups renders a partition one command to a line, quoted.
//
// It is quoted and one to a line because the two partitions a failure prints
// differ in where the boundaries are rather than in which keys are present, and
// printed as one flat list they read identically: the first version of this
// failure printed two different groupings as the same line of text and left the
// reader to count.
func quotedGroups(groups []string) string {
	var out strings.Builder
	for _, group := range groups {
		out.WriteString("  " + strconv.Quote(group) + "\n")
	}
	return out.String()
}

// joinedGroups renders a grouping of key positions as the command arguments it
// becomes, sorted, so that two groupings can be compared without depending on
// the order the driver happened to issue them in.
//
// The order within a group is kept, because that is the order the caller's keys
// were given in and a command that reordered them would return results the
// caller could not line up. The order between groups is not, because nothing
// promises it and a driver that issued its groups concurrently would be failed
// by a comparison that cared.
func joinedGroups(keys []string, groups [][]int) []string {
	out := make([]string, 0, len(groups))
	for _, group := range groups {
		named := make([]string, 0, len(group))
		for _, at := range group {
			named = append(named, keys[at])
		}
		out = append(out, strings.Join(named, " "))
	}
	slices.Sort(out)
	return out
}

// thePatternOnTheWireIsTheSharedEscaping is the third observation.
//
// MATCH takes a glob and a caller's prefix is not one, so the prefix is escaped
// before it is sent and the escaping is a wire format for the same reason the
// slot is: it is the question the server is asked. Two drivers that escaped
// differently would ask two different questions for one call to Scan, and the
// one that escaped less would enumerate keys the caller never asked for. Both
// the argument and its consequence are checked, because an argument that is
// right and an enumeration that is wrong would mean the escaping never reached
// the command.
func thePatternOnTheWireIsTheSharedEscaping(t *testing.T) {
	// A prefix carrying a glob metacharacter, because a prefix without one is
	// escaped to itself and would pass whatever the driver did.
	const prefix = `a*b`
	want := rediswire.MatchPattern(prefix)
	if want == prefix+"*" {
		t.Fatalf("the shared escaping leaves %q alone, so this case decides nothing", prefix)
	}

	for _, driver := range driverNames() {
		t.Run(driver, func(t *testing.T) {
			h := newHarness(t)
			h.server.FlushAll()
			store := h.open(t, driver, "pattern")
			ctx := t.Context()

			const wanted, unwanted = `a*b/wanted`, `axxb/unwanted`
			for _, key := range []string{wanted, unwanted} {
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					t.Fatalf("writing %q: %v", key, err)
				}
			}

			rec := h.record(t)
			scanner, ok := store.(iqkvs.Scanner)
			if !ok {
				t.Fatal("the driver does not enumerate, so the pattern reaches nothing here")
			}
			var found []string
			for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Limit: 16}) {
				if err != nil {
					t.Fatalf("enumerating: %v", err)
				}
				found = append(found, key)
			}

			sent := matchArguments(rec.withName("SCAN"))
			if len(sent) == 0 {
				t.Fatal("the enumeration sent no SCAN with a MATCH, so the prefix was filtered here rather than asked of the server and the pattern is unobservable")
			}
			for _, pattern := range sent {
				if pattern != want {
					t.Errorf("the driver asked the server for %q and the shared escaping of %q is %q; a prefix is a literal and a glob is not",
						pattern, prefix, want)
				}
			}
			if !slices.Equal(found, []string{wanted}) {
				t.Errorf("enumerating the prefix %q yielded %v; %q begins with the prefix and %q only matches it as a glob",
					prefix, found, wanted, unwanted)
			}
		})
	}
}

// matchArguments returns the MATCH argument of every recorded SCAN that carries
// one.
//
// The keyword is matched case-insensitively for the same reason the command
// name is: each client library chooses how it spells the arguments it builds,
// and neither driver decides it.
func matchArguments(scans [][]string) []string {
	var out []string
	for _, args := range scans {
		for at := 0; at+1 < len(args); at++ {
			if strings.EqualFold(args[at], "MATCH") {
				out = append(out, args[at+1])
			}
		}
	}
	return out
}

// theEnvelopeAndThePrograms is the fourth observation, and it has one subject
// rather than two.
//
// The envelope and the Lua programs go on the wire only where a version is
// kept, and the compare-and-swap strategies of criterion 34 are implemented in
// driver/redis alone: driver/goredis publishes a note saying it keeps no
// version rather than a token it does not maintain. So what is decided here is
// that the driver which does write them writes the shared package's bytes and
// names the shared package's digests, and the other driver's absence from the
// case is a consequence of the mapping rather than a gap in it.
//
// It is still a cross-module observation. This package is in the dev module and
// the format is in the root module's internal/rediswire, so a copy of the
// encoder left behind in driver/redis would pass every test inside driver/redis
// and fail here.
func theEnvelopeAndThePrograms(t *testing.T) {
	h := newHarness(t)
	h.server.FlushAll()
	store := h.openVersioned(t, "envelope")
	swapper, ok := store.(iqkvs.CompareAndSwapper)
	if !ok {
		t.Fatal("the versioned store keeps no version, so the envelope reaches nothing here")
	}

	// A payload with a bar in it, because the envelope is bar-separated and a
	// reader that split on the last bar rather than the first would pass over a
	// payload without one.
	payload := []byte("payload|with|bars")
	rec := h.record(t)
	swapped, _, err := swapper.CompareAndSwap(t.Context(), "wire/versioned", iqkvs.Version{}, payload, iqkvs.WriteOptions{})
	if err != nil {
		t.Fatalf("creating a versioned value: %v", err)
	}
	if !swapped {
		t.Fatal("the create was refused, so nothing was written and nothing below decides anything")
	}
	sent := rec.take()

	// Where a new key's version starts is the server's clock to say, so the
	// version is read back out of the server's own keyspace, through neither
	// driver, and the bytes have to be what the shared encoder gives for it.
	stored, err := h.server.Get("wire/versioned")
	if err != nil {
		t.Fatalf("reading the server's own keyspace: %v", err)
	}
	_, version := rediswire.DecodeEnvelope([]byte(stored))
	if version < 1 {
		t.Fatalf("the driver stored %q, in which the shared decoder finds no version", stored)
	}
	if want := string(rediswire.EncodeEnvelope(version, payload)); stored != want {
		t.Errorf("the driver stored %q and the shared encoder gives %q for the same value at the same version", stored, want)
	}

	// The programs, identified by the digest the server caches them under. Two
	// texts that differed by a byte would be two entries in that cache, so a
	// digest this driver sends that the shared package does not know is a
	// program the shared package is not the source of.
	known := map[string]string{}
	sources := map[string]string{}
	for _, script := range rediswire.ScriptsFor(rediswire.RepEnvelope).All() {
		known[script.SHA] = script.Name
		sources[script.Source] = script.Name
	}

	digests := 0
	for _, args := range commandsNamed(sent, "EVALSHA") {
		if len(args) == 0 {
			continue
		}
		digests++
		if _, ok := known[args[0]]; !ok {
			t.Errorf("the driver sent EVALSHA %s and the shared package's programs for this representation are %v; a digest the shared package does not know names a program it did not produce",
				args[0], slices.Sorted(maps(known)))
		}
	}
	if digests == 0 {
		t.Error("the write sent no EVALSHA, so the programs are unobservable here and this case decides nothing")
	}

	// The emulator caches no script, so the driver falls back to EVAL with the
	// text, which is the NOSCRIPT recovery path. That makes the source itself
	// observable, and a driver carrying its own copy of a program would send a
	// text the shared package does not hold.
	for _, args := range commandsNamed(sent, "EVAL") {
		if len(args) == 0 {
			continue
		}
		if _, ok := sources[args[0]]; !ok {
			t.Errorf("the driver sent a program the shared package does not hold:\n%s", args[0])
		}
	}
}

// commandsNamed returns the arguments of every recorded command of one name.
//
// It reads a record already taken rather than taking one, because the envelope
// case needs the same traffic twice: once for the digests and once for the
// sources.
func commandsNamed(recorded [][]string, name string) [][]string {
	var out [][]string
	for _, cmd := range recorded {
		if len(cmd) > 0 && strings.EqualFold(cmd[0], name) {
			out = append(out, cmd[1:])
		}
	}
	return out
}

// maps yields the keys of a map, so that a failure can name what was known
// without depending on the order the map iterates in.
func maps(m map[string]string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}
