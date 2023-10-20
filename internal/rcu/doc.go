// Package rcu decides when a superseded copy-on-write generation may be reused.
//
// A copy-on-write table publishes a new generation by building it to one side
// and swapping a pointer. The swap is the easy part. The difficulty is the
// generation the swap displaced: a reader that started before the swap is still
// walking it, so it can be neither freed nor overwritten at the swap itself.
// criterion 9 asks whether recycling those generations beats leaving them
// to the garbage collector, and this package holds both answers so that the
// comparison is between recycling and not recycling rather than between a
// mechanism and nothing. Ring recycles; Heap allocates and lets the collector
// clean up. They share one interface, Reclaimer, so a table can be built once
// and measured against both.
//
// # Why three slots
//
// Ring keeps a fixed ring of three generations. Three is the smallest number
// that does not stall a writer. One slot holds the published generation. A
// second holds the generation it superseded, which readers that started earlier
// are still on. A writer that wants to publish again while such a reader is
// still running needs somewhere to build the next generation, and that is the
// third. Two slots would force the writer to wait for the last reader of the
// generation before last, which is precisely the case the scheme exists to
// absorb. A fourth slot would only ever be used by a writer that publishes
// twice over while one reader runs, and a writer that far ahead of its readers
// is bounded by the memory its generations occupy rather than by the number of
// slots, so the ring stops at three.
//
// # The state word
//
// Every slot carries one state word. Bit zero is set from the moment the writer
// reserves the slot until the moment it retires it. The remaining bits count the
// guards that hold the slot. A word of zero therefore means the slot is free,
// and a slot is claimed only by a compare and swap from zero. Everything below
// follows from that single encoding.
//
// # What a reader observes
//
// A reader loads the published token, which packs the generation number with
// the index of the slot holding it, increments that slot's guard count, and
// loads the published token again. If the two loads agree, the guard counts and
// the reader may read the payload until it releases. If they disagree, the
// reader undoes its increment and retries, having touched no payload.
//
// The increment is conditional on the slot still being owned. A slot the writer
// has retired is one the published token no longer names, so a reader that
// finds one is holding a stale token and starts again without touching the
// count. That condition costs the reader nothing, because such a reader was
// going to fail the recheck anyway, and it buys the writer an honest answer: a
// slot no reader holds is never counted as held, so the free slot a writer
// looks for is never hidden from it by a reader that is only passing through.
// What the count can still briefly include is a reader that announced itself on
// the published generation and had that generation superseded and retired
// before it rechecked. Guards therefore reports an upper bound, and a count of
// zero is exact.
//
// The recheck is what makes the increment safe. The published token only ever
// moves to a strictly greater generation number, so two loads that return the
// same token bracket an interval in which the token never changed, and the
// increment happened inside that interval. Throughout that interval the slot
// named by the token held the current generation and had not been retired, so
// bit zero of its state word was set, so the word was not zero, so no writer
// could have claimed it. The reader's increment therefore landed on a slot it
// is entitled to, and from that increment until its release the count keeps the
// word non-zero.
//
// Generation numbers occupy the upper sixty-two bits of the token and only
// increase, so a token is never reused and the recheck cannot be fooled by a
// slot that was retired and republished in the window.
//
// # What a writer may do
//
// One writer publishes at a time; the copy-on-write table that owns a ring
// already holds a lock across a publication, and Ring relies on it. That writer
// may reserve a free slot at any moment, overwrite the payload it gets back,
// publish it, and retire the slot the publication superseded. It may do all of
// that while any number of readers hold guards on any generation, and none of
// those steps waits for a reader. Only Reserve can wait, and only when all three
// slots are in use, which means a reader is holding the generation before last.
//
// The one slot a writer may retire is the slot Publish handed back. Retiring the
// generation the ring is still publishing, or publishing a slot the writer has
// already given back, would leave the published token naming a slot the ring
// counts as free, and a reader has no way to tell such a token from a sound one.
// Ring therefore keeps that invariant itself and panics on the writer that
// breaks it, rather than trusting the caller with a rule nothing checks.
//
// # Why a retired generation cannot be reused while a guard exists
//
// Retire clears bit zero of the state word. Release decrements the guard count.
// Whichever of the two brings the word to zero makes the slot free, and only
// then can the compare and swap in Reserve succeed. A guard that exists has
// contributed to the count, so the word is not zero, so the compare and swap
// fails and the writer looks elsewhere. Reuse of a held generation is therefore
// not a race that is unlikely to be lost; it is a state the encoding cannot
// represent.
//
// Ordering comes from the atomics themselves. The writer's stores into a
// payload precede its store of the published token, which precedes a reader's
// load of that token, which precedes its reads of the payload. In the other
// direction, a reader's last read of a payload precedes its release, which is a
// read-modify-write on the state word, which precedes the compare and swap that
// claims the slot again. Both edges are on the same words that carry the
// protocol, so the race detector sees them too.
//
// # What the caller must not do
//
// A pointer returned by Acquire is valid only until the matching Release. A
// reader that keeps one for longer is reading a generation the writer may be
// overwriting, and no amount of guarding afterwards recovers it. A guard is
// held by one reader at a time and must be released before it is acquired
// again. A writer must not call Reserve while holding a guard, because Reserve
// may wait for that very guard to be released.
package rcu
