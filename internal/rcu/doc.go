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
// Ring keeps a ring of three generations. Three is the smallest number
// that does not stall a writer. One slot holds the published generation. A
// second holds the generation it superseded, which readers that started earlier
// are still on. A writer that wants to publish again while such a reader is
// still running needs somewhere to build the next generation, and that is the
// third. Two slots would force the writer to wait for the last reader of the
// generation before last, which is precisely the case the scheme exists to
// absorb. A fourth slot would only ever be used by a writer that publishes
// twice over while one reader runs, and a writer that far ahead of its readers
// is bounded by the memory its generations occupy rather than by the number of
// slots, so the ring starts at three.
//
// Three is where it starts rather than where it stops. A writer that finds all
// three held, and that is still finding them held after it has offered the
// processor to somebody else a bounded number of times, allocates a fourth
// rather than wait any longer. Why it must not wait is below, under what a
// writer may do. The slots it adds are ordinary slots: they take their turn in
// the rotation, they are recycled like the rest, and the ring keeps them, so a
// ring that was starved once holds the number of generations that starvation
// showed were held at once. That number is worth reading rather than hiding,
// which is why Generations reports it: a ring never gives a payload back, so
// what it has built is what the collector goes on marking, and a caller
// reporting its own garbage-collector cost has to ask rather than assume three.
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
// The recheck is what makes the increment safe. The published token moves to a
// strictly greater generation number on every publication, until the counter
// wraps and starts again, so two loads that return the same token bracket an
// interval in which the token never changed, and the reader's increment fell
// inside that interval. The wrap is the only way that inference fails, and the
// paragraph on generation numbers below says what reaching it would take. Throughout that interval the slot
// named by the token held the current generation and had not been retired, so
// bit zero of its state word was set, so the word was not zero, so no writer
// could have claimed it. The reader's increment therefore landed on a slot it
// is entitled to, and from that increment until its release the count keeps the
// word non-zero.
//
// Generation numbers occupy the upper forty-eight bits of the token and only
// increase until they wrap, so the recheck cannot be fooled by a slot that was
// retired and republished in the window unless the counter has gone the whole
// way round inside it. That takes two to the forty-eight publications on one
// ring, which is three hundred and twenty-six days at ten million a second, all
// of it between one reader's two loads of the token. The declaration of the
// fields in rcu.go carries the arithmetic and the reason forty-eight is the
// right width. The wrap itself is handled rather than assumed away: the
// generation number skips zero, because a zero generation number in slot zero
// packs into a published word of zero, and that is the word that means nothing
// has been published at all.
//
// The lower sixteen bits carry the slot's index, and an index names the same
// slot for the life of the ring: slots are added but never taken away, so a
// reader that loaded a token some time ago and looks the slot up now is looking
// at the slot that token described, whatever the ring has done since.
//
// # What a writer may do
//
// One writer publishes at a time; the copy-on-write table that owns a ring
// already holds a lock across a publication, and Ring relies on it. That writer
// may reserve a free slot at any moment, overwrite the payload it gets back,
// publish it, and retire the slot the publication superseded. It may do all of
// that while any number of readers hold guards on any generation, and none of
// those steps waits for a reader. Only Reserve pauses at all, and only when
// every slot is in use, which means a reader is holding the generation before
// last.
//
// That pause is bounded, and the bound is a correctness property rather than a
// tuning choice. The reader Reserve is waiting for may be the caller itself: a
// table that lets a caller write from inside an iterator's callback holds a
// guard on the generation being walked while it takes the lock the write needs.
// Two goroutines doing that on one table used to wait for each other for ever,
// one of them spinning on a processor rather than blocked, so the runtime's own
// deadlock detector never fired. A writer that allocates instead pays one
// generation for a case in which waiting was never going to end. Callers are
// therefore free to reserve while holding a guard, and Reserve never deadlocks
// against a guard, whoever holds it.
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
// again. A writer may call Reserve while holding a guard, and gets a fresh
// generation rather than a wait if the guard it holds is the one that would
// otherwise have had to go.
package rcu
