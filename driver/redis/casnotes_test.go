package redis

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestTheNotesACASStoreSupersedesAreTheOnesTheStoreUnderneathPublishes holds
// the matching to what it matches.
//
// The notes a compare-and-swap store has to drop are recognised by their
// opening words, which is a string comparison against prose somebody else
// maintains. What stops that from rotting quietly is this: every opening named
// in casnotes.go begins exactly one note of the store this one is built on, so
// rewording a note there fails here rather than leaving a note that contradicts
// a capability bit on every compare-and-swap store.
func TestTheNotesACASStoreSupersedesAreTheOnesTheStoreUnderneathPublishes(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	// The store underneath is opened with the flag that adds the conditional
	// note, because a superseded opening that only ever appears in one
	// configuration is one this check would otherwise hold to a descriptor that
	// cannot carry it.
	notes := h.open(t, WithAllowFlush()).Descriptor().Notes

	for _, opening := range []string{noteNoCASClaimed, noteBytesUnknown, noteLenIsDBSIZE, noteNoClear, noteFlushPermitted} {
		matched := 0
		for _, note := range notes {
			if strings.HasPrefix(note, opening) {
				matched++
			}
		}
		if matched != 1 {
			t.Errorf("%q begins %d of the notes the store underneath publishes, want exactly one: %v", opening, matched, notes)
		}
	}
}

// TestNoNoteContradictsTheDescriptorItIsIn is the descriptor's prose held to
// the descriptor's fields.
//
// A caller acts on the notes. A note saying that no compare-and-swap is claimed
// yet, on a store whose capabilities include the comparison and whose method
// set implements it, is a lie whichever half is right, and nothing in the
// toolkit reads a note. So each one that can be checked against a field is.
func TestNoNoteContradictsTheDescriptorItIsIn(t *testing.T) {
	for _, subject := range casSubjects() {
		// Both configurations, because the note that named a method no
		// compare-and-swap store has was published only by the one nothing here
		// used to open: a check that drove the default alone could not fail on
		// it, and did not.
		for _, permitted := range []bool{false, true} {
			t.Run(subject.name()+flushSuffix(permitted), func(t *testing.T) {
				subject.checkNotes(t, permitted)
			})
		}
	}
}

// flushSuffix names the configuration a subtest ran in.
func flushSuffix(permitted bool) string {
	if permitted {
		return "/allowflush"
	}
	return ""
}

// checkNotes holds one store's notes to the descriptor they are part of.
func (s casSubject) checkNotes(t *testing.T, flushPermitted bool) {
	t.Helper()
	subject := s
	h := newHarness(t, configAnswers, defaultSettings())
	subject.drive(t, h)
	var extra []Option
	if flushPermitted {
		extra = append(extra, WithAllowFlush())
	}
	store := subject.openCASWith(t, h, extra...)
	desc := store.Descriptor()

	for _, note := range desc.Notes {
		switch {
		case strings.HasPrefix(note, noteNoCASClaimed):
			t.Errorf("a store that advertises the comparison says it is not claimed yet: %q", note)
		case strings.Contains(note, "FlushDB"):
			// The method is on the store Open returns and not on this
			// one, so a note sending a reader to it sends them to
			// something they cannot reach from what they hold.
			t.Errorf("a note names a method this store does not have: %q", note)
		case strings.HasPrefix(note, noteLenIsDBSIZE) && !desc.Capabilities.Has(iqkvs.CapLen):
			t.Errorf("a store with no count explains what its count is: %q", note)
		case strings.HasPrefix(note, noteBytesUnknown) && !desc.Capabilities.Has(iqkvs.CapBytes):
			t.Errorf("a store with no size explains what its size is: %q", note)
		}
	}

	// The notes that must be there are the ones a caller cannot get
	// from a field: which strategy this is, and what it took away.
	if !containsNote(desc.Notes, "Compare-and-swap is "+subject.mode.String()) {
		t.Errorf("no note says which of the five strategies this store uses: %v", desc.Notes)
	}
	if subject.versioning && !containsNote(desc.Notes, "There is no counter.") {
		t.Error("a versioned store drops the counter and no note says why")
	}
	if !subject.versioning && containsNote(desc.Notes, "There is no counter.") {
		t.Error("a store that keeps the counter carries the note explaining its absence")
	}
	if desc.Capabilities.Has(iqkvs.CapLen) != desc.Capabilities.Has(iqkvs.CapBytes) {
		t.Error("the count and the size are one interface and this store advertises one of them")
	}
	// A flag a caller set and this store cannot honour is said to be
	// inert rather than left to look as though it had been honoured.
	if flushPermitted && !containsNote(desc.Notes, "Config.AllowFlush is set and gives this store nothing") {
		t.Errorf("a store opened with the flag says nothing about what it does with it: %v", desc.Notes)
	}
	if !flushPermitted && containsNote(desc.Notes, "Config.AllowFlush is set") {
		t.Errorf("a store opened without the flag carries the note about it: %v", desc.Notes)
	}
}

// containsNote reports whether any note carries this text.
func containsNote(notes []string, text string) bool {
	for _, note := range notes {
		if strings.Contains(note, text) {
			return true
		}
	}
	return false
}

// TestTheReasonForDroppingTheCounterHoldsForEveryVersionedMode is the prose held
// to the strategies it is written about.
//
// The note and the mapping document used to give one reason for every versioned
// mode, and it was the envelope's: that the arithmetic would have to happen
// inside a program. It does not hold for the watched transaction, which
// increments with the server's own INCRBY and moves the version with INCR
// beside it, so the note now says which part is impossible and which part is a
// decision. This holds it to naming the envelope as the impossible one rather
// than claiming all four are.
func TestTheReasonForDroppingTheCounterHoldsForEveryVersionedMode(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	for _, subject := range casSubjects() {
		if !subject.versioning {
			continue
		}
		t.Run(subject.name(), func(t *testing.T) {
			subject.drive(t, h)
			store := subject.openCAS(t, h)
			var counter string
			for _, note := range store.Descriptor().Notes {
				if strings.HasPrefix(note, "There is no counter.") {
					counter = note
				}
			}
			if counter == "" {
				t.Fatal("a versioned store carries no note about the counter it dropped")
			}
			if !strings.Contains(counter, "envelope") {
				t.Errorf("the note does not say which mode cannot carry a counter at all: %q", counter)
			}
			if subject.mode != CASEnvelope && !strings.Contains(counter, "could be done") {
				t.Errorf("the note does not say that this mode's counter is a decision rather than an impossibility: %q", counter)
			}
		})
	}
}
