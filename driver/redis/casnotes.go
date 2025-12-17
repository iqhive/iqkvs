package redis

import "strings"

// The notes a compare-and-swap store must not repeat from the store it is built
// on.
//
// A descriptor's notes are part of the descriptor rather than decoration around
// it. A caller acts on what they say, so a note that denies a capability the
// same descriptor advertises is a lie whichever half is right, and a store that
// claims the comparison cannot carry the note saying nothing claims it yet.
//
// They are matched by their opening words rather than by their position,
// because a position would follow whatever the store underneath happens to list
// fourth. What stops the opening words from drifting is a test: it holds each
// of these to a note the store underneath really publishes, so rewording one
// there fails here rather than quietly leaving a false note on every
// compare-and-swap store.
const (
	// noteNoCASClaimed is the note saying that no strategy is claimed yet,
	// which every store built on one falsifies by existing.
	noteNoCASClaimed = "Compare-and-swap and versions are not claimed yet."
	// noteBytesUnknown is the note explaining why the size is advertised and
	// answers the documented unknown, which is false of a store that advertises
	// neither the size nor the count.
	noteBytesUnknown = "Bytes reports unknown, for ever."
	// noteLenIsDBSIZE is the note explaining what the count is, on a store that
	// has one.
	noteLenIsDBSIZE = "Len is DBSIZE,"
	// noteNoClear is the note about the missing Clear, which sends a reader to
	// a method that belongs to the store Open returns rather than to this one.
	noteNoClear = "There is no Clear."
	// noteFlushPermitted is the note the store underneath publishes when its
	// configuration permits the command that empties the database. It names
	// FlushDB and Clear, and a compare-and-swap store has neither, so it is
	// false here in both halves however the flag is set.
	noteFlushPermitted = "FlushDB is permitted."
)

// notesFor is the descriptor's notes for a compare-and-swap store.
//
// It is the notes of the store underneath, less the ones this strategy has just
// made false, plus the ones the strategy adds. Removing is the half that is
// easy to forget and is the half a caller is hurt by, because a note that
// contradicts a capability bit is read by a person rather than by a check.
func (c *casBase) notesFor(base []string) []string {
	superseded := c.supersededNotes()
	out := make([]string, 0, len(base)+4)
	for _, note := range base {
		if supersedes(superseded, note) {
			continue
		}
		out = append(out, note)
	}
	return append(out, c.strategyNotes()...)
}

// supersededNotes are the openings of the notes this store must not repeat.
func (c *casBase) supersededNotes() []string {
	notes := []string{noteNoCASClaimed, noteNoClear, noteFlushPermitted}
	if c.strategy.reserves() {
		// The count and the size are gone from this store, so the two notes
		// explaining what they answer describe methods it does not have.
		notes = append(notes, noteBytesUnknown, noteLenIsDBSIZE)
	}
	return notes
}

// supersedes reports whether a note is one of the ones being replaced.
func supersedes(openings []string, note string) bool {
	for _, opening := range openings {
		if strings.HasPrefix(note, opening) {
			return true
		}
	}
	return false
}
