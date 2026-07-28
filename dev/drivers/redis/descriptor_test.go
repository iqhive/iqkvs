package redisdrivers

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// divergence is one descriptor field the two drivers are permitted to differ
// on, and why.
//
// The reason is the whole point of the type. A comparison with an exemption
// list and no reasons is a comparison somebody silences by adding a line, and
// the failure this package exists to catch is exactly that: a capability that
// diverges quietly, reaches the capability matrix, and is read by a caller as a
// promise one of the two drivers does not keep. So a field is on this list only
// with a sentence a person wrote, and [TestEveryPermittedDivergenceCarriesA
// Reason] holds each of them to being one.
type divergence struct {
	// Field is the dotted path of the descriptor field.
	Field string
	// Why is what a reader needs in order to agree that the difference is real
	// rather than a defect somebody has stopped looking at.
	Why string
}

// permittedDivergences is the named list the descriptor comparison allows, and
// it is the only place a difference between the two drivers is written down.
//
// There are four entries and three of them are one fact: a descriptor has to
// say which driver and which client library produced it. The fourth is the
// prose, and it is kept narrow by two further checks rather than by trust: one
// requires every note about the server to appear in both drivers, and the other
// holds the list of notes exempted from that to naming notes somebody publishes
// today.
//
// What is not on the list is worth reading as carefully as what is. Client-side
// caching is the one capability the two client libraries really differ on, and
// it reaches no field here: driver/goredis does not offer it, so neither store
// has it configured, so nothing in the descriptor moves and the difference is a
// note. An entry that exempted a field nothing differs on would be an exemption
// waiting to hide a defect, which is why
// [TestEveryPermittedDivergenceCarriesAReason] fails one.
//
// It is a function rather than a variable because a package-level slice is
// package-level state, and a test that sorted or appended to it would change
// what every later test in the binary saw.
func permittedDivergences() []divergence {
	return []divergence{
		{
			Field: "Driver",
			Why: "Two drivers ship and an error has to say which of them produced it. " +
				"A caller reading a failure in a log needs to know whether the store was reached through rueidis or through go-redis, because that is where they would go to look, and a shared name would make the two indistinguishable in exactly the situation where the difference matters.",
		},
		{
			Field: "Implementation",
			Why: "The field exists to tell two configurations apart precisely, and the client library is part of the configuration. " +
				"It names the library, the deployment shape and whether the transport is secured, and a caller comparing two descriptors is entitled to see which library is in their process.",
		},
		{
			Field: "Revision",
			Why: "It is the client library and the version this binary is linked against, read from the build information. " +
				"Two drivers over two libraries cannot report one revision, and a revision that named the driver rather than the library would stop answering the question it exists for, which is what code is actually in the process.",
		},
		{
			Field: "Notes",
			Why: "Notes are prose a caller displays and nothing branches on, and each driver has facts the other does not: client-side caching is a note only where the library offers one, and the two drivers are at different points of criterion 34, so each says something different about the version it does not publish. " +
				"The exemption is narrow rather than blanket: TestEveryBackendNoteAppearsInBothDrivers requires every note about the server to appear in both, and the only notes it lets one driver keep are the ones somebody wrote out whole in exemptNotes, so a fact about Redis cannot be stated by one driver and dropped by the other.",
		},
	}
}

// TestTheTwoDescriptorsAgreeFieldByField is the second of the four agreements.
//
// Both drivers are opened against one server and every field of the two
// descriptors must be equal unless it is on the named list. The comparison is
// by reflection over the whole struct rather than by a list of fields somebody
// wrote, because a field added to the descriptor after this was written would
// otherwise be compared by nothing at all.
//
// It runs under every row of [noteConfigurations] rather than under one
// configuration, and that is not only for the notes' sake. A field that agrees
// when nothing is configured and disagrees when something is would be a
// difference a caller meets and no check here ever saw, and the one row where a
// field really does move is the one only driver/redis can express, which is why
// a row carries divergences of its own with a reason each.
func TestTheTwoDescriptorsAgreeFieldByField(t *testing.T) {
	for _, cfg := range noteConfigurations() {
		t.Run(cfg.Name, func(t *testing.T) {
			first, second := cfg.open(t, inProcessBackend(t, cfg))

			permitted := map[string]bool{}
			for _, d := range permittedDivergences() {
				permitted[d.Field] = true
			}
			for _, d := range cfg.Diverges {
				permitted[d.Field] = true
				if len(d.Why) < 120 {
					t.Errorf("the reason %s gives for %s is %d characters; a field a configuration is allowed to move needs a reason somebody can disagree with", cfg.Name, d.Field, len(d.Why))
				}
				a, b := descriptorValue(t, first, d.Field), descriptorValue(t, second, d.Field)
				if reflect.DeepEqual(a, b) {
					t.Errorf("%s permits %s to differ and under it the two drivers agree, so the entry exempts nothing and the next reader would believe a difference exists where none does", cfg.Name, d.Field)
				}
			}

			for _, field := range comparedFields(first, second) {
				t.Run(field, func(t *testing.T) {
					a, b := descriptorValue(t, first, field), descriptorValue(t, second, field)
					equal := reflect.DeepEqual(a, b)
					switch {
					case equal && permitted[field]:
						t.Skipf("the list permits %s to differ and today it does not, which is not a failure: %v", field, a)
					case equal:
						return
					case permitted[field]:
						return
					default:
						t.Errorf("the two drivers disagree about %s under the %s configuration: %s says %v and %s says %v.\n"+
							"Either this is a defect in one of them, or it is a real difference between the client libraries and belongs in permittedDivergences, or in this configuration's own list, with a reason a person wrote.",
							field, cfg.Name, rueidisDriver, a, goredisDriver, b)
					}
				})
			}
		})
	}
}

// TestAFieldTakenOffTheListFailsTheComparison decides that the comparison has
// teeth.
//
// A comparison with an allow-list is only worth what removing an entry costs,
// and until something drives that, an entry added to silence a failure and an
// entry that describes a real difference look the same. This takes the list
// away and requires the comparison to fail, over the fields that really do
// differ today.
func TestAFieldTakenOffTheListFailsTheComparison(t *testing.T) {
	first, second := bothDescriptors(t)

	differing := 0
	for _, d := range permittedDivergences() {
		a, b := descriptorValue(t, first, d.Field), descriptorValue(t, second, d.Field)
		if !reflect.DeepEqual(a, b) {
			differing++
		}
	}
	if differing == 0 {
		t.Fatal("no permitted divergence actually diverges, so the comparison would pass with the list deleted and nothing here decides anything")
	}

	// And the other way round: a field that is not on the list must be one the
	// comparison would fail on if it ever moved.
	for _, field := range []string{"Capabilities", "Consistency", "Atomicity", "Expiration", "Limits", "Scan"} {
		if slices.ContainsFunc(permittedDivergences(), func(d divergence) bool { return d.Field == field }) {
			t.Errorf("%s is on the permitted list; it describes the backend rather than the client library, and two drivers that disagreed about it would not be one store", field)
		}
	}
}

// TestEveryPermittedDivergenceCarriesAReason holds the list to being a record
// rather than a switch.
//
// A reason of a few words is a reason nobody can disagree with, which is the
// same as no reason at all. The length is a crude test and it is the only one a
// program can make; whether the sentence is true is a reviewer's job, and
// naming the field in it is what makes that job possible.
func TestEveryPermittedDivergenceCarriesAReason(t *testing.T) {
	first, second := bothDescriptors(t)
	known := map[string]bool{}
	for _, field := range comparedFields(first, second) {
		known[field] = true
	}

	for _, d := range permittedDivergences() {
		t.Run(d.Field, func(t *testing.T) {
			if !known[d.Field] {
				t.Errorf("the list permits %s to differ and the comparison walks no such field, so the entry exempts nothing", d.Field)
			}
			if len(d.Why) < 120 {
				t.Errorf("the reason for %s is %d characters; an exemption from the one check that holds the two drivers to being one store needs a reason somebody can disagree with", d.Field, len(d.Why))
			}
			if strings.Contains(d.Why, "TODO") || strings.Contains(d.Why, "for now") {
				t.Errorf("the reason for %s says the difference is temporary, which is a defect somebody has stopped looking at rather than an exemption", d.Field)
			}
		})
	}
}

// noteExemption is one note a single driver is allowed to publish alone, and
// why.
//
// The type is the fix for what the first two versions of this list were, and
// the same reader walked round both.
//
// The first was four substrings matched anywhere in a note, and two of them,
// "retries" and "Compare-and-swap", are ordinary words a note about the server
// naturally contains: a note added to driver/goredis alone saying "The server
// retries nothing on a caller's behalf, and an eviction of this store's keys is
// silent" is a fact about the backend stated by one driver and dropped by the
// other, and the exemption for a client's retry policy swallowed it. An
// exemption a sentence can wander into is not an exemption.
//
// The second wrote the note's opening sentence out and matched that by
// equality, which was walked round one level up rather than through: an
// exemption matched the opening and then exempted the whole note, so the same
// sentence about the server, moved into the second position of the note about
// client-side caching, was never compared with the other driver at all. A note
// carries one claim per sentence, and an exemption that names only the first
// sentence exempts the rest of them unread.
//
// So an exemption names the note whole, word for word, beside the driver that
// publishes it and the reason the asymmetry is the client library's rather than
// the server's. What that costs is that rewording a note in a driver fails
// [TestEveryNoteExemptionNamesANotePublishedToday] until somebody copies the new
// wording here, and the cost is the check: a sentence added to an exempt note is
// then a sentence somebody decided to exempt, rather than one carried in by the
// note it was placed inside.
type noteExemption struct {
	// Driver is the one driver permitted to publish the note, so that the same
	// note appearing alone in the other driver is still a failure.
	Driver string
	// Note is the whole note, word for word, matched by equality against what
	// the driver publishes rather than searched for inside it or matched by its
	// opening sentence.
	Note string
	// Why is what a reader needs in order to agree that the fact belongs to one
	// client library rather than to the server they both talk to.
	Why string
}

// exemptNotes is the named list of notes one driver may publish alone.
//
// Everything not on it is a fact about Redis, and a fact about Redis is true
// whichever client library carries the commands, so a caller who read one
// descriptor and not the other would be missing it.
//
// Three of the six entries name notes the plain configuration never publishes,
// and that is the third thing this list had to learn. A comparison that opened
// one configuration compared one configuration's notes: driver/redis publishes
// a note only when Config.ClientSideCacheTTL is set, and driver/goredis
// publishes two about a client somebody else built, one for a retry policy that
// resends a write and one for a missing context deadline. All three were
// outside the comparison rather than exempt from it, which is worse, because
// nothing said so. The rows of [noteConfigurations] open a store that publishes
// each of them, so each is now a note somebody decided to exempt.
//
// The two about a lent client are the ones to read carefully, because they are
// the only entries where one driver reports something the other does not
// report at all rather than something the other has no equivalent of.
// driver/goredis reads the retry setting and the context setting off the client
// it was lent and publishes what it read; driver/redis reads nothing off a lent
// rueidis client and so says nothing. That is an asymmetry in what two adapters
// tell a caller about somebody else's client, and it is exempt here because the
// subject of this check is facts about the server: the same Redis is on the end
// of both sockets and neither note says anything about it. Whether driver/redis
// ought to read and publish its own client library's policy is a question for
// that module, and it is recorded in the checkpoint rather than settled here.
//
// The notes are reproduced here in full because that is what an exemption is
// for: the reader of this list is deciding about the whole note, including the
// sentences after the opening, and a list that named only openings would be
// asking them to agree to prose it does not show them.
//
// It is a function rather than a variable for the reason the divergence list is:
// a package-level slice is package-level state.
func exemptNotes() []noteExemption {
	return []noteExemption{
		{
			Driver: goredisDriver,
			Note: "Client-side caching is not offered here. go-redis has one, and in the version window this driver supports it is marked as an API that may change in a minor release, " +
				"so claiming it would be publishing a capability whose contract this driver cannot hold stable for a caller. " +
				"A deployment that wants it today uses driver/redis, whose client library has had one since before this driver was written.",
			Why: "Client-side caching is the one capability the two client libraries really differ on, and the difference is the library's rather than the server's: the same Redis serves both, and rueidis has had a tracking cache since before this driver was written while go-redis marks its own as an API that may change in a minor release. " +
				"A caller reading the go-redis descriptor is being told which library they are in rather than anything about the backend, so the note belongs to one driver.",
		},
		{
			Driver: rueidisDriver,
			Note: "Compare-and-swap and versions are not claimed yet. Which of the strategies of section 34 this driver uses is criterion 34, " +
				"and a version token published before that decision would change under the callers who stored it.",
			Why: "Which compare-and-swap strategy a driver uses is criterion 34, and the two drivers are at different points of that decision: this one implements the five candidates and publishes no version until a default is chosen, so its note says the claim is still to come. " +
				"The server affords the same strategies to both; what differs is how far each adapter has gone, which is this repository's business and not Redis's.",
		},
		{
			Driver: goredisDriver,
			Note: "Compare-and-swap and versions are not claimed by this driver. The strategies of section 34 are implemented in driver/redis, " +
				"and this driver does not publish a version token it does not maintain.",
			Why: "The other half of the same asymmetry, and it is stated differently because it means something different: this driver implements none of criterion 34's strategies and sends a caller to driver/redis, rather than holding a decision open. " +
				"A version token published by a driver that maintains none would be a token whose meaning changed under whoever stored it, so the note records a permanent boundary rather than a temporary one.",
		},
		{
			Driver: rueidisDriver,
			Note: "Client-side caching is on for the single-key reads, Get and Append. " +
				"A value may be served from this process for up to the configured bound, and the server invalidates it when the key changes, so the bound is a ceiling on staleness rather than the staleness itself. " +
				"Consistency is reported as eventual for that reason. GetMany is not cached, so a batch read can be fresher than a single-key read of the same key.",
			Why: "Client-side caching is the capability the two client libraries really differ on, and this is the note the difference produces once a store is actually opened with it: rueidis has a tracking cache and go-redis marks its own as an API that may change in a minor release, so only one of the two drivers offers the option at all. " +
				"Nothing in the note is a fact about Redis. The server invalidates a key for whichever client asked it to, and what the note describes is where a read is answered from in this process, which is the library's business and the caller's, not the backend's.",
		},
		{
			Driver: goredisDriver,
			Note: "The client was lent to this store with retries on, so the client resends a command that failed on its connection. " +
				"A write that reached the server and lost its reply may therefore be applied twice, and this store reports the second attempt's outcome as though it were the only one. " +
				"Section 6 asks an adapter not to do this; a client built by Open has retries off, and this one was not built by Open.",
			Why: "The note is about a client the caller built and lent, and about a default that client library chose: go-redis resends a command that failed on its connection unless somebody turns that off, and a resent write is a write the caller is told was applied once. " +
				"driver/redis publishes no counterpart because it reads no retry setting off a lent rueidis client, so the asymmetry is in what each adapter reports about somebody else's client rather than in what the two servers do, and the server is the same server either way.",
		},
		{
			Driver: goredisDriver,
			Note: "The client was lent to this store without ContextTimeoutEnabled, so a deadline on the caller's context does not bound the wait for a reply: a call whose context expires in a millisecond still waits the client's own read timeout. " +
				"The portable contract makes the caller's context the bound on an operation, and a client built by Open sets that option; this one was not built by Open.",
			Why: "The other default the same lent client carries: go-redis ignores the deadline on the caller's context unless ContextTimeoutEnabled is set, so a call whose context has expired goes on waiting for the client's own read timeout. " +
				"It is a fact about the client library's option handling rather than about Redis, which knows nothing of a caller's context, and driver/redis publishes no counterpart because rueidis has no such option to report.",
		},
	}
}

// firstSentence returns the note's opening sentence, including its full stop.
//
// Nothing is decided by it any more. An exemption is matched against the whole
// note, and this names a subtest and a failure, because a note is a paragraph
// and a subtest named after a paragraph is a subtest nobody can run by name.
//
// It also separates the two failures a reader has to tell apart, which an
// equality over whole notes reports as one absence: a note that is gone, where
// the exemption goes with it, and a note that was reworded, where the exemption
// follows it.
func firstSentence(note string) string {
	if at := strings.Index(note, ". "); at >= 0 {
		return note[:at+1]
	}
	return note
}

// exemptedFor reports whether a note published by one driver is one the list
// permits that driver to publish alone.
//
// The whole note is compared, because an exemption matched on an opening
// exempts whatever the rest of the note later comes to say, and what it would
// come to say is exactly the thing this package exists to catch: a fact about
// the server that one driver states and the other does not.
func exemptedFor(driver, note string) bool {
	for _, e := range exemptNotes() {
		if e.Driver == driver && e.Note == note {
			return true
		}
	}
	return false
}

// TestEveryBackendNoteAppearsInBothDrivers is what keeps the Notes exemption
// narrow.
//
// Notes are prose and the two drivers legitimately have different ones, so the
// field is on the permitted list. What is not legitimate is a fact about the
// server stated by one driver and dropped by the other: the note that another
// client can evict any key, or that Bytes reports unknown for ever, is true
// whichever library carries the commands, and a caller who read one descriptor
// and not the other would be missing it.
//
// The client-specific notes are in [exemptNotes], each written out whole beside
// the driver that publishes it, so a note added to one driver and not the other
// fails unless somebody wrote down which note it is and why. A sentence added
// to an exempt note fails it too, because the note is then not the note that
// was written out.
//
// Every row of [noteConfigurations] is compared, which is the third thing this
// test had to grow. Comparing one configuration compared only the notes a
// caller gets without asking for anything, so a note published under
// Config.AllowFlush, under Config.ClientSideCacheTTL, over a lent client or
// against a server that evicts was outside the comparison entirely, and a
// reader who put a fact about the server in one of those places was never
// contradicted.
//
// A fact about Redis is a fact about Redis under every configuration, and what
// this test decides is narrower than that: it decides the rows. A note is
// compared where some row publishes it and nowhere else, so what the matrix
// delivers here is that every Config field is named by a row rather than that
// every configuration is opened. A reader has twice published a note in
// driver/goredis that no row reaches, once under a second value of a field a row
// names and once under two fields no row sets together, and both times this test
// passed. [TestEveryConfigurationOptionIsNamed] is where the two classes are
// written down with what would narrow them further.
func TestEveryBackendNoteAppearsInBothDrivers(t *testing.T) {
	for _, cfg := range noteConfigurations() {
		t.Run(cfg.Name, func(t *testing.T) {
			first, second := cfg.open(t, inProcessBackend(t, cfg))
			compareNotes(t, cfg.Name, first, second)
		})
	}
}

// compareNotes requires every note either descriptor carries to be carried by
// the other, in both directions, unless the list exempts it.
//
// It is a function of its own because the same comparison is made against the
// in-process server here and against the pinned containers in
// integration_test.go, and a second copy of it would be a comparison that could
// drift from this one in exactly the way the two drivers are not allowed to.
func compareNotes(t *testing.T, configuration string, first, second iqkvs.Descriptor) {
	t.Helper()
	for _, pair := range []struct {
		from, to         iqkvs.Descriptor
		fromName, toName string
	}{
		{from: first, to: second, fromName: rueidisDriver, toName: goredisDriver},
		{from: second, to: first, fromName: goredisDriver, toName: rueidisDriver},
	} {
		for _, note := range pair.from.Notes {
			if exemptedFor(pair.fromName, note) {
				continue
			}
			if !slices.Contains(pair.to.Notes, note) {
				t.Errorf("under the %s configuration %s publishes a note about the backend that %s does not:\n  %s\n"+
					"A fact about the server is true whichever client library carries the commands, and it is true under every configuration. If this one is not a fact about the server, add it to exemptNotes with the note written out whole, the driver that publishes it and why it belongs to one client library.",
					configuration, pair.fromName, pair.toName, note)
			}
		}
	}
}

// TestEveryNoteExemptionNamesANotePublishedToday holds the exemption list to
// being a record of something real.
//
// It is the rule the descriptor allow-list already applies to itself: an entry
// that exempts a field the comparison walks nothing for exempts nothing, and so
// does an entry naming a note no driver publishes under any configuration the
// comparison opens. Both are the same failure, which is a list nobody has read
// since the thing it described went away, and a list like that is where the
// next quietly dropped fact will sit.
//
// Because the entry is the note whole, this is also what reports a note whose
// wording moved on. That is the working half of the exemption being an equality
// over the whole text: a driver cannot add a sentence to an exempt note without
// this test naming the sentence and asking somebody to agree to it.
//
// The entry must also be needed. A note both drivers publish passes the
// comparison on its own, so exempting it says a difference exists where none
// does, and the next person to read the list would believe it.
//
// The whole matrix is searched rather than one configuration, because three of
// the entries name notes the plain configuration does not publish at all: one
// is published only with Config.ClientSideCacheTTL set and two only over a lent
// client. An entry is satisfied by any row publishing it, and refuted by any
// row publishing it from the other driver.
func TestEveryNoteExemptionNamesANotePublishedToday(t *testing.T) {
	published := notesUnderEveryConfiguration(t)

	for _, e := range exemptNotes() {
		t.Run(firstSentence(e.Note), func(t *testing.T) {
			if _, ok := published[e.Driver]; !ok {
				t.Fatalf("the entry names the driver %q and this package compares %s and %s", e.Driver, rueidisDriver, goredisDriver)
			}

			publishing, twice := []string(nil), []string(nil)
			for _, configuration := range published[e.Driver] {
				matching := 0
				for _, note := range configuration.notes {
					if note == e.Note {
						matching++
					}
				}
				switch {
				case matching == 1:
					publishing = append(publishing, configuration.name)
				case matching > 1:
					twice = append(twice, configuration.name)
				}
			}

			for _, configuration := range twice {
				t.Errorf("%s publishes this note more than once under the %s configuration, so the entry does not say which of them is exempt", e.Driver, configuration)
			}

			if len(publishing) == 0 && len(twice) == 0 {
				reworded := ""
				for _, configuration := range published[e.Driver] {
					for _, note := range configuration.notes {
						if firstSentence(note) == firstSentence(e.Note) {
							reworded = note
						}
					}
				}
				switch {
				case reworded != "":
					t.Errorf("%s publishes a note opening with this entry's first sentence and the rest of it is not what the entry says:\n  published: %s\n  exempted:  %s\n"+
						"An exemption names the note whole, because the sentences after the opening are where a fact about the server would otherwise sit uncompared. Either copy the note as it now reads, having read what was added to it, or take the entry away if the difference it records has gone.",
						e.Driver, reworded, e.Note)
				default:
					t.Errorf("%s publishes no note with this text under any configuration the comparison opens, so the entry exempts nothing.\n"+
						"Either the note was reworded, in which case the entry follows it; or it is gone, in which case so is the exemption; or it is published only under a configuration no row reaches, in which case the row is what is missing.", e.Driver)
				}
			}

			other := rueidisDriver
			if e.Driver == rueidisDriver {
				other = goredisDriver
			}
			for _, configuration := range published[other] {
				if slices.Contains(configuration.notes, e.Note) {
					t.Errorf("%s publishes this note too, under the %s configuration, so the comparison would pass without the entry and the entry records a difference that does not exist", other, configuration.name)
				}
			}

			if len(e.Why) < 120 {
				t.Errorf("the reason is %d characters; an exemption from the check that keeps a fact about the server in both descriptors needs a reason somebody can disagree with", len(e.Why))
			}
			if strings.Contains(e.Why, "TODO") || strings.Contains(e.Why, "for now") {
				t.Error("the reason says the difference is temporary, which is a defect somebody has stopped looking at rather than an exemption")
			}
		})
	}
}

// publishedNotes is what one driver published under one configuration.
//
// The configuration's name travels with the notes because a failure that said
// only that a note is published by both drivers would leave a reader opening
// every row to find out where.
type publishedNotes struct {
	name  string
	notes []string
}

// notesUnderEveryConfiguration opens both drivers under every row of the matrix
// and returns what each published, by driver.
func notesUnderEveryConfiguration(t *testing.T) map[string][]publishedNotes {
	t.Helper()
	out := map[string][]publishedNotes{rueidisDriver: nil, goredisDriver: nil}
	for _, cfg := range noteConfigurations() {
		first, second := cfg.open(t, inProcessBackend(t, cfg))
		out[rueidisDriver] = append(out[rueidisDriver], publishedNotes{name: cfg.Name, notes: first.Notes})
		out[goredisDriver] = append(out[goredisDriver], publishedNotes{name: cfg.Name, notes: second.Notes})
	}
	return out
}

// bothDescriptors opens both drivers against one server and returns what each
// says about it.
func bothDescriptors(tb testing.TB) (first, second iqkvs.Descriptor) {
	tb.Helper()
	h := newHarness(tb)
	h.server.FlushAll()
	first = iqkvs.Inspect(h.open(tb, rueidisDriver, "compared"))
	h.server.FlushAll()
	second = iqkvs.Inspect(h.open(tb, goredisDriver, "compared"))
	return first, second
}

// descriptorFields returns the name of every field of the descriptor.
//
// It is read from the type rather than written out, because a field added after
// this was written is exactly the field nobody would think to compare.
func descriptorFields() []string {
	t := reflect.TypeFor[iqkvs.Descriptor]()
	out := make([]string, 0, t.NumField())
	for field := range t.Fields() {
		out = append(out, field.Name)
	}
	return out
}

// comparedFields is what the comparison actually walks: every field of the
// descriptor, with the support map opened out into one entry per capability.
//
// The map is opened out because an exemption has to be as narrow as the
// asymmetry it records. Comparing the whole map means an entry on the permitted
// list would exempt every support level at once, and a driver that quietly
// dropped a level from native to emulated would then be exempt along with the
// one difference somebody meant to allow.
func comparedFields(first, second iqkvs.Descriptor) []string {
	var out []string
	for _, field := range descriptorFields() {
		if field == "Support" {
			continue
		}
		out = append(out, field)
	}

	seen := map[string]bool{}
	for _, d := range []iqkvs.Descriptor{first, second} {
		for capability := range d.Support {
			seen[capability.String()] = true
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, "Support["+name+"]")
	}
	slices.Sort(names)
	return append(out, names...)
}

// descriptorValue returns one field of a descriptor, by name.
//
// Support entries are addressed as Support[name] so that a single capability's
// level can be exempted without exempting the whole map, which is the
// difference between recording one real asymmetry and switching the check off.
func descriptorValue(tb testing.TB, d iqkvs.Descriptor, field string) any {
	tb.Helper()
	if name, ok := strings.CutPrefix(field, "Support["); ok {
		name = strings.TrimSuffix(name, "]")
		for capability, level := range d.Support {
			if capability.String() == name {
				return level
			}
		}
		return "no entry for " + name
	}
	value := reflect.ValueOf(d).FieldByName(field)
	if !value.IsValid() {
		tb.Fatalf("the descriptor has no field named %s", field)
	}
	return value.Interface()
}
