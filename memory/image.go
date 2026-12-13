package memory

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// The image format.
//
// There is one image format in this repository and this is not a second one.
// [arena.WriteImage] and [arena.ReadImage] own the header, and with it the
// magic, the format version, the byte-order mark, the two checksums and the
// refusal to size anything from a length the file claims. What they carry is an
// arena: one flat buffer with no pointer in it. A store's image is that arena
// with the index packed into the end of it, so that the whole image is still a
// header followed by a buffer.
//
//	the arena's padding byte, which keeps offset zero out of circulation
//	every key and every value, back to back
//	one thirty-two byte index record per entry
//
// A record is the key's [arena.Ref], the value's [arena.Ref], the revision and
// the expiry, big-endian in that order, which is the same shape and the same
// order as [arena.Entry] holds in memory. Every number in an image is therefore
// big-endian, which is what lets a machine of one architecture read what a
// machine of another wrote.
//
// The index is at the end because a builder appends and cannot go back to fill
// in a space reserved at the front, and it needs no offset field of its own:
// the header already records how many entries there are and the records are
// fixed width, so the index begins exactly thirty-two bytes per entry short of
// the payload's end. A reader derives that position from the payload it
// actually received rather than from anything the file asserts about itself.
const (
	// imageRecordSize is one index record. It is [arena.Entry]'s thirty-two
	// bytes because it is that entry, written down.
	imageRecordSize = 32

	// The index record's field offsets, named so that the writer and the
	// reader cannot drift apart.
	imageRecKey = 0
	imageRecVal = 8
	imageRecVer = 16
	imageRecExp = 24
)

// MaxImageItemBytes is the largest key, and the largest value, that an image
// can carry.
//
// It begins as the format's limit rather than the store's. An index record
// names its key and its value by packing an offset and a length into eight
// bytes each, and the length gets twenty-four bits of that, so nothing from
// sixteen megabytes upwards has a reference that could describe it.
//
// A store that offers the image capability takes it as its own limit too, since
// accepting an item it could never save is taking what it cannot keep. It is
// therefore refused at the write, on every entry point, and it is published in
// Descriptor().Limits, so a caller reading the limit and a caller relying on the
// refusal are told the same thing. [Config.MaxKeyBytes] and
// [Config.MaxValueBytes] still tighten it; they no longer have to be set for the
// store to be honest about it.
const MaxImageItemBytes = arena.MaxLen

// imageEntry is one entry on its way into or out of an image.
type imageEntry struct {
	key string
	rec engine.Record
}

// SaveImage writes the store's contents to w as one checksummed, versioned,
// big-endian image.
//
// It costs a second copy of the store. The image is assembled in memory before
// a byte reaches w, because the header carries a checksum of the payload and a
// checksum cannot be written before the bytes it covers exist, so saving a
// store holding n bytes of keys and values needs about n bytes more, plus
// thirty-two bytes per entry for the index and one slice header pair per entry
// while the entries are collected. A store too large to hold twice is a store
// too large to image, and the honest answer is to say so here rather than to
// discover it as an allocation failure.
//
// What is in the image is what an operation could see when the walk reached it.
// Entries whose expiry has passed are not written even when no sweep has
// reclaimed them yet, since they are absent to every operation and an image
// carrying them would restore data the store it came from no longer had.
//
// On a table that can take a snapshot the image is one instant. On the others
// it is a walk, so an entry written into a part of the table the walk has
// already passed is not in the image; Descriptor().Scan.MayMiss says which
// engine is which. Either way the image is a snapshot and not a journal, and
// taking one changes nothing about the store's durability, which is none.
//
// A key or a value larger than [MaxImageItemBytes] cannot be written at all,
// and one of exactly that size can: the refusals here and on the write path are
// both strictly greater than, so the constant is the largest item that works
// rather than the first that does not. This said "or more" and was off by one,
// which costs a caller sizing its keys or its values against the sentence a
// byte it never had to give up. The write path refuses an oversized item, so
// this refusal is a backstop rather than the first notice, and it stays because
// it is the last thing between a damaged invariant and a half-written file. It names the key rather than the byte
// count alone: if an oversized item ever does reach here, in a store of
// millions of entries, the count alone is something its owner has to go and
// find.
func (s *store) SaveImage(ctx context.Context, w io.Writer) error {
	if err := s.check(ctx, iqkvs.OpSaveImage); err != nil {
		return err
	}

	entries, err := s.imageEntries(ctx)
	if err != nil {
		return err
	}
	payload, err := buildImagePayload(entries)
	if err != nil {
		return s.imageErr(iqkvs.OpSaveImage, err)
	}

	// The waste the header reports is zero because an image is built fresh:
	// nothing in it is a superseded value that a rebuild would reclaim. The
	// padding byte and the index are structure rather than waste, and counting
	// them would tell a tool that a freshly written image is already worth
	// compacting.
	if err := arena.WriteImage(w, payload, uint64(len(entries)), 0); err != nil {
		return s.imageErr(iqkvs.OpSaveImage, err)
	}
	return nil
}

// LoadImage replaces the store's contents with the image read from r.
//
// It costs the whole image in memory and a pause for every writer. The image is
// read, checked and decoded in full before the store is touched, because a load
// that had already applied half an image when it met a bad checksum would leave
// behind a state that never existed anywhere; the swap then takes every shard's
// lock at once, so writers wait for the whole of it rather than for a shard of
// it. Keys and values are copied out of the image buffer rather than aliasing
// it, which costs an allocation per key and per value and is what lets the
// buffer be collected instead of being pinned in its entirety by the smallest
// value in it.
//
// A corrupt, truncated or foreign image leaves the store exactly as it was and
// returns [iqkvs.ErrCorrupt]. So does an image whose contents this store cannot
// hold: an entry count beyond whichever of [Config.MaxEntries] and the table's
// own bound is tighter, a key or value beyond the configured limits, or, on a
// store that evicts, a share of the image landing in one shard that exceeds
// that shard's share of the bound. All three are refused before the swap rather
// than evicted or truncated during it, because refusing is the only answer that
// keeps a load all or nothing when the machine reading the image is configured
// more tightly than the machine that wrote it.
//
// The shard is named because a cache does not keep its bound as one number. It
// divides the bound across its shards, and a load whose keys hash unevenly is
// refused by a shard that is over its share while the image is still well
// inside the published bound; an image that got past a whole-store test alone
// was made to fit by evicting the contents the caller still had, and then
// refused anyway. Whether a given image fits is therefore a question about the
// hashing and not only about the count, and the honest thing a caller can rely
// on is that a refusal costs them nothing, not that a particular fraction of
// the bound always loads.
//
// Watchers receive one [iqkvs.EventReset] and no per-key events. A subscriber
// that saw the old contents and then the new ones as ordinary puts and deletes
// would have no way to know its view had been replaced rather than edited.
//
// The swap is one indivisible batch, so no concurrent writer interleaves with
// it. Whether a concurrent reader can observe it half applied is the table's
// own answer, the same one Descriptor().Atomicity gives for an atomic batch: a
// table that partitions its data publishes one partition at a time, and a
// reader walking between two publications sees the earlier partitions replaced
// and the later ones not. The unsharded engines swap in one publication.
//
// Two things a load does not carry over. Revisions are recorded in the image
// but the table allocates its own, and a store's version tokens are stamped
// with the instance that issued them, so a token taken before a load is
// rejected after one rather than silently matching an unrelated entry. And
// expiries are absolute instants: an image loaded onto a machine whose clock
// differs from the writer's expires its entries by the reader's clock.
//
// A load is a lifecycle operation and is not ordered against concurrent writes
// to keys the image does not carry. The keys it removes are the ones the store
// held when it enumerated them, so a key created between that enumeration and
// the swap survives the load, and is counted: the entry count moves by what the
// swap did rather than being set to the size of the image, so the key that
// survived is not also a slot the store has forgotten it is holding.
//
// Two loads at once are ordered against each other, and this is the one thing
// a load does serialise. The window above is the reason it has to: each load
// removes only what it enumerated, so two of them interleaving would each leave
// behind the keys the other wrote in between, and the store would finish
// holding the union of two images rather than either of them. The second load
// therefore waits for the first, and the store ends as whichever of them
// finished last says. Callers need not serialise loads themselves.
func (s *store) LoadImage(ctx context.Context, r io.Reader) error {
	if err := s.check(ctx, iqkvs.OpLoadImage); err != nil {
		return err
	}

	payload, head, err := arena.ReadImage(r)
	if err != nil {
		return s.imageErr(iqkvs.OpLoadImage, err)
	}
	return s.loadPayload(payload, head)
}

// loadPayload decodes a validated image and replaces the store's contents
// with it. Every key and value is copied out of payload, so the store holds
// nothing of it once this returns, and a small value kept for long does not
// keep the whole image in memory with it.
func (s *store) loadPayload(payload *arena.Arena, head arena.Header) error {
	entries, index, err := decodeImage(payload, head)
	if err != nil {
		return s.imageErr(iqkvs.OpLoadImage, err)
	}
	if err := s.admitImage(entries); err != nil {
		return err
	}
	return s.replaceWithImage(entries, index)
}

// imageEntries collects what the image will hold.
//
// A snapshot is used where the table has one, because that is the difference
// between an image of one instant and an image of a walk.
func (s *store) imageEntries(ctx context.Context) ([]imageEntry, error) {
	var (
		out     []imageEntry
		aborted error
	)
	honourContext := s.cfg.checkContext()

	visit := func(key string, r engine.Record) bool {
		// Walking ten million entries takes long enough that a cancelled
		// context should stop it rather than be noticed at the end. It is
		// checked every few thousand entries rather than every entry, because
		// the walk holds a table's lock and the check must not become the
		// expensive part of it.
		if honourContext && len(out)%4096 == 0 {
			if err := ctx.Err(); err != nil {
				aborted = err
				return false
			}
		}
		out = append(out, imageEntry{key: key, rec: r})
		return true
	}

	now := s.nowIfNeeded()
	switch snapshotter, ok := s.table.(engine.Snapshotter); {
	case ok:
		view := snapshotter.Snapshot()
		view.Range(now, visit)
		view.Release()
	default:
		s.table.Range(now, visit)
	}
	if aborted != nil {
		return nil, aborted
	}
	return out, nil
}

// buildImagePayload packs the entries into an arena: keys and values first,
// then the fixed-width index that names them.
//
// The sizes are checked in the pass that measures them, before a byte is
// copied. The arena would refuse an oversized append on its own, but it can
// only report the length and the limit, and by then the failure has cost a copy
// of everything that came before it.
func buildImagePayload(entries []imageEntry) (*arena.Arena, error) {
	size := len(entries) * imageRecordSize
	for _, e := range entries {
		if len(e.key) > MaxImageItemBytes {
			return nil, imageTooLarge(iqkvs.ErrKeyTooLarge, "key", e.key, len(e.key))
		}
		if len(e.rec.Val) > MaxImageItemBytes {
			return nil, imageTooLarge(iqkvs.ErrValueTooLarge, "value of key", e.key, len(e.rec.Val))
		}
		size += len(e.key) + len(e.rec.Val)
	}
	// Sized once from what is about to be appended, so that a large store is
	// one allocation rather than a sequence of doublings that copy the whole
	// image on the way up.
	builder := arena.NewBuilder(size)

	refs := make([]arena.Ref, 0, 2*len(entries))
	for _, e := range entries {
		key, err := builder.AppendString(e.key)
		if err != nil {
			return nil, err
		}
		value, err := builder.AppendString(e.rec.Val)
		if err != nil {
			return nil, err
		}
		refs = append(refs, key, value)
	}

	var record [imageRecordSize]byte
	for i, e := range entries {
		binary.BigEndian.PutUint64(record[imageRecKey:imageRecVal], uint64(refs[2*i]))
		binary.BigEndian.PutUint64(record[imageRecVal:imageRecVer], uint64(refs[2*i+1]))
		binary.BigEndian.PutUint64(record[imageRecVer:imageRecExp], e.rec.Ver)
		//nolint:gosec // an expiry is a signed instant and travels as its bits, which the reader converts back
		binary.BigEndian.PutUint64(record[imageRecExp:], uint64(e.rec.Exp))
		if _, err := builder.Append(record[:]); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}

// imageTooLarge reports a key or a value the image format cannot name.
//
// The key is in the message because that is the only thing that makes the
// failure actionable, and it is shortened because a key can itself be megabytes
// long and an error nobody can read names nothing at all.
func imageTooLarge(sentinel error, what, key string, n int) error {
	const most = 64
	shown := key
	if len(shown) > most {
		shown = shown[:most] + "..."
	}
	return fmt.Errorf("%w: memory: the %s %q is %d bytes and an image carries at most %d",
		sentinel, what, shown, n, MaxImageItemBytes)
}

// decodeImage turns a payload into entries, refusing anything that does not
// describe itself consistently.
//
// It returns the entries and the set of their keys, because the caller needs
// both and building the set here is what detects an image naming one key twice.
// A duplicate is refused rather than resolved: two records for one key means
// the image is damaged, and picking either of them would be a guess.
func decodeImage(payload *arena.Arena, head arena.Header) ([]imageEntry, map[string]struct{}, error) {
	//nolint:gosec // an arena's size is a slice length, so it is never negative
	size := uint64(payload.Size())

	// The index's size is checked against the bytes that actually arrived
	// rather than multiplied out from the header's count, so an entry count
	// this payload could not possibly hold costs a comparison and an error.
	// Everything sized from head.Entries below is therefore sized from real
	// bytes: at thirty-two bytes of payload per record, the entries this
	// allocates for are entries the reader has already been handed.
	if head.Entries > (size-1)/imageRecordSize {
		return nil, nil, fmt.Errorf("%w: memory: an image of %d bytes cannot hold %d entries",
			iqkvs.ErrCorrupt, size, head.Entries)
	}
	contentEnd := size - head.Entries*imageRecordSize

	entries := make([]imageEntry, 0, head.Entries)
	index := make(map[string]struct{}, head.Entries)

	for i := range head.Entries {
		ref, err := arena.NewRef(contentEnd+i*imageRecordSize, imageRecordSize)
		if err != nil {
			return nil, nil, err
		}
		record, err := payload.Bytes(ref)
		if err != nil {
			return nil, nil, err
		}

		key, err := imageContent(payload, arena.Ref(binary.BigEndian.Uint64(record[imageRecKey:imageRecVal])), contentEnd)
		if err != nil {
			return nil, nil, err
		}
		value, err := imageContent(payload, arena.Ref(binary.BigEndian.Uint64(record[imageRecVal:imageRecVer])), contentEnd)
		if err != nil {
			return nil, nil, err
		}
		if _, duplicate := index[key]; duplicate {
			return nil, nil, fmt.Errorf("%w: memory: the image names one key twice", iqkvs.ErrCorrupt)
		}

		//nolint:gosec // the expiry travelled as its bits and is a signed instant again here
		exp := int64(binary.BigEndian.Uint64(record[imageRecExp:]))
		if exp == physicalNow {
			// The one deadline a store may not hold, raised by a nanosecond to
			// the smallest one it may. An image names whatever sixty-four bits
			// it likes and a written deadline can never be this one, so this is
			// the only door it has; see [physicalNow] for why the door is shut.
			// Nothing a caller can observe changes: the entry has expired at
			// every clock reading either way, so it is invisible before and
			// after, and what it gains is that the physical view can see the
			// slot it is holding, which is what a load enumerates and what the
			// count kept against [Config.MaxEntries] is taken from.
			exp++
		}
		index[key] = struct{}{}
		entries = append(entries, imageEntry{
			key: key,
			rec: engine.Record{
				Val: value,
				Ver: binary.BigEndian.Uint64(record[imageRecVer:imageRecExp]),
				Exp: exp,
			},
		})
	}
	return entries, index, nil
}

// imageContent resolves one key or value and copies it out of the payload.
//
// The copy is the point: a string aliasing the image buffer would keep the
// whole image alive for as long as the store holds the smallest value in it,
// which is the retention hazard this package warns about everywhere else.
//
// A reference that reaches into the index is refused. Nothing a writer produces
// does that, so it is damage, and refusing it keeps a decoded key or value made
// of index bytes out of the store.
func imageContent(payload *arena.Arena, ref arena.Ref, contentEnd uint64) (string, error) {
	//nolint:gosec // a reference's length is twenty-four bits, so it is never negative
	if ref.Offset()+uint64(ref.Len()) > contentEnd {
		return "", fmt.Errorf("%w: memory: an image reference reaches past the %d bytes of content into the index",
			iqkvs.ErrCorrupt, contentEnd)
	}
	bytes, err := payload.Bytes(ref)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}

// admitImage refuses an image this store cannot hold, before anything has been
// replaced.
//
// Both bounds are consulted and not just the configured one.
// [Config.MaxEntries] is the front end's own admission gate; the table's
// [engine.Traits] bound is the one a table that keeps its own capacity enforces
// for itself, and an evicting table has the second whether or not the front end
// is also holding the first. Reading only the configuration left this refusal
// dead on the one engine that has a capacity, and the image then reached the
// swap: the table made room for it by evicting the contents the caller still
// had, the batch failed for capacity anyway, and the caller was told the load
// was refused while the store it was refused for had been emptied. That is
// observable with both admissions removed, and what it costs the cache is not
// one thing: the entries it destroys are the ones its evictions reached on the
// way to the refusal, and where those fall is decided by hashing that is seeded
// per store instance. A five entry cache offered an image of twenty was emptied
// outright at one shard, and at the default it came out of the refusal holding
// fewer entries than it went in with in most runs and the same number in the
// rest. So there is no count to state here, and the two figures that used to be
// stated were one draw each from that. What is fixed is that a refused load
// destroyed entries at all, and
// TestALoadTooLargeForACacheLeavesTheCacheAsItWas is what pins it, at the
// default and over a range of image sizes.
//
// The whole-store bound is necessary and not sufficient, because an evicting
// table does not keep its bound as one number. It divides it across its shards
// and refuses per shard, in the reservation that runs before a batch is
// applied, having evicted on the way to refusing. So an image well inside the
// published bound is still impossible when the hashing puts more of it into one
// shard than that shard's share, and the whole-store test waves it through into
// exactly the swap this refusal exists to prevent. Observed before the
// per-shard test was here, on a default cache bounded at a thousand and holding
// nine hundred of its own keys: images well inside the published bound returned
// ErrCapacity having evicted the caller's entries first, while smaller ones
// loaded cleanly. Which sizes fall on which side of that is not fixed, because
// the hashing is seeded per store instance, and
// TestALoadTooLargeForACacheLeavesTheCacheAsItWas is written to suit: it asserts
// what a refusal must cost rather than which size is refused.
//
// The per-shard reasoning is [store.admitAtomicBatch]'s, unchanged, because the
// question is the same one. Every key the image carries is written by the swap
// and everything else in the shard is removed by it, so what the load leaves in
// a shard is exactly the image's keys that hash to it, and that count against
// the shard's share is the whole test.
func (s *store) admitImage(entries []imageEntry) error {
	if limit := s.imageEntryLimit(); limit > 0 && int64(len(entries)) > limit {
		s.rejected.Add(1)
		return s.err(iqkvs.OpLoadImage, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	}

	// Built unconditionally rather than behind a second copy of the test
	// [store.admitAtomicBatch] opens with. A load already allocates a string
	// per key and a string per value out of the image buffer, so two slices and
	// a hash per entry are not what makes it expensive, and a condition written
	// down in two places is a condition that eventually holds in one of them.
	keys := make([]string, len(entries))
	hashes := make([]uint64, len(entries))
	for i, e := range entries {
		keys[i] = e.key
		hashes[i] = s.table.Hash(e.key)
	}
	if err := s.admitAtomicBatch(iqkvs.OpLoadImage, keys, hashes); err != nil {
		return err
	}

	for _, e := range entries {
		if err := s.validateString(iqkvs.OpLoadImage, e.key, e.rec.Val); err != nil {
			return err
		}
	}
	return nil
}

// imageEntryLimit is the smallest entry bound in force, or zero when nothing
// bounds this store.
//
// The two bounds are not alternatives. A store can be configured with one while
// its table keeps another, and a load has to satisfy whichever is tighter,
// because the bound that is not consulted here is the one that will be met
// during the swap, where there is nothing left to refuse.
func (s *store) imageEntryLimit() int64 {
	limit := s.cfg.MaxEntries
	if own := s.table.Traits().MaxEntries; own > 0 && (limit <= 0 || own < limit) {
		limit = own
	}
	return limit
}

// replaceWithImage swaps the store's contents for the image's, in one batch.
//
// The lock is held across the whole of it, enumeration and swap together,
// because the enumeration is what the swap acts on: a second load that wrote
// between the two would leave keys the first load never enumerated and so never
// removes. It serialises loads against each other and against nothing else.
func (s *store) replaceWithImage(entries []imageEntry, index map[string]struct{}) error {
	s.replacing.Lock()
	defer s.replacing.Unlock()

	if err := s.applyImage(entries, index); err != nil {
		return err
	}

	// Published after the silence has lifted and not from inside it, which is
	// the whole reason the swap is a separate function.
	//
	// The silence is store wide, and the argument for that is that an ordinary
	// write racing a load is a write the following reset tells the subscriber
	// to go and re-read. The argument only holds while the reset does follow. A
	// write silenced after the reset had been published would be a write no
	// reset covers, so a subscriber that resynchronised on that reset would
	// hold a stale value for that key until something wrote it again, which is
	// the opposite of what the silence is for. Ordinary writes land in the
	// silenced region in quantity: a twenty thousand entry load against one
	// goroutine writing a single key swallowed between seven and thirteen
	// thousand of its writes over three runs on a loaded machine, so the tail
	// after the reset is not a region nothing reaches. It was arranged rather
	// than reproduced, because the tail was a few instructions long; widening
	// it to fifty milliseconds in a scratch tree showed writes landing in it
	// and being dropped, and TestALoadPublishesItsResetAfterTheSilenceHasLifted
	// pins the order without widening anything.
	s.hub.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: time.Unix(0, s.clock.NowNanos())})
	return nil
}

// applyImage is the swap itself, and it is the region in which per key events
// are suspended.
//
// The table publishes a change event from inside the section it applies the
// change in, which is what gives a subscriber an order it can rebuild from. A
// load is the one operation that must not be described that way: it is a
// replacement, not a few thousand edits, and it says so with the single reset
// its caller publishes. Suspended by a defer, so that every way out of here,
// including the capacity failure below, lifts it.
func (s *store) applyImage(entries []imageEntry, index map[string]struct{}) error {
	defer s.hub.silenceChanges()()

	// Every place in the store is put beyond reach of a claim before anything
	// is enumerated, and stays there until the swap has finished. It is what
	// makes the bound hold across a load, and it is not a lock on the write
	// path: a creating write that arrives while it is up is not refused, it
	// waits and asks again; see [store.update].
	//
	// The load's admission decided that the image fits under the bound, and it
	// decided that against the image alone. Every key created between that
	// decision and the swap survived the load, because the swap removes only
	// what it enumerated, and each of them was admitted against a count that
	// still described the contents the load was about to throw away. So an
	// image of exactly the bound loaded into a store at that bound finished
	// over it: sixteen writers creating keys beside a load of five hundred and
	// twelve entries left a store bounded at five hundred and twelve holding as
	// many as seven hundred and forty, in nineteen rounds out of thirty.
	//
	// The bar is lifted by the deferred call below rather than by stating what
	// the store now holds, and the count is moved by what the swap did. Stating
	// it would be shorter and it would be wrong for the one write the bar
	// cannot stop; see [store.fence] for what that write is. What the movement
	// buys is that the count still equals what the table holds, which is not
	// the same as the bound holding: an entry the walk missed is in the store
	// and in the count, and the store is over its bound by exactly that many.
	// The bound is kept by the fence covering the whole table.
	//
	// Only a store that keeps a bound of its own bars anything. A store with no
	// bound has nothing for a survivor to break, and a store whose table keeps
	// the bound by evicting has a table that will evict the survivor like any
	// other entry, so neither pays for the bar or for the wait below.
	if s.gated {
		s.entries.bar()
		defer s.entries.unbar()

		// Waited for before anything is enumerated. A write admitted before the
		// bar went up may not have published yet, and the walk below takes no
		// lock at all on the tables whose readers take none; see [store.fence].
		s.fence()
	}

	carries := false
	for _, e := range entries {
		if e.rec.Exp != 0 {
			// Before the swap, not after: until this is set the read path
			// passes a zero time to the table, and an expired entry from the
			// image would be visible until the first expiring write arrived.
			s.markExpiryInUse()
			carries = true
			break
		}
	}

	// The removals are enumerated at [physicalNow], so this sees what is
	// physically in the table rather than what an operation can see. An entry
	// whose expiry has passed and which no sweep has reached is invisible
	// either way, and it is still occupying space that a load is supposed to
	// reclaim. It was enumerated at the zero time, which is the visible view
	// for every entry whose deadline is negative, and such an entry was then
	// never queued for removal at all: it survived a load that was supposed to
	// replace the store's contents, and stayed visible afterwards.
	keys := make([]string, 0, len(entries))
	s.table.Range(physicalNow, func(key string, _ engine.Record) bool {
		if _, carried := index[key]; !carried {
			keys = append(keys, key)
		}
		return true
	})

	// Removals first, so that the table never transiently holds the old
	// entries and the new ones at once. On the bounded engine that transient
	// is the difference between loading an image that fits and evicting part
	// of it on the way in.
	removals := len(keys)
	for _, e := range entries {
		keys = append(keys, e.key)
	}

	var delta int64
	if len(keys) > 0 {
		hashes := make([]uint64, len(keys))
		for i, k := range keys {
			hashes[i] = s.table.Hash(k)
		}
		// [physicalNow] again, the same instant the enumeration used, so that
		// the batch also acts on what is physically in the table. A removal
		// must remove an entry whose expiry has passed, since that entry is the
		// space a load exists to reclaim; at a real time such an entry is
		// reported as absent and the slot would leak.
		results, err := s.table.UpdateMany(hashes, keys, physicalNow,
			func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				if i < removals {
					return engine.Record{}, engine.ActionDelete, nil
				}
				return entries[i-removals].rec, engine.ActionSet, nil
			}, true)
		if err != nil {
			// The batch itself applied nothing, so the store still holds what
			// it held. On a table that evicts that is not the whole story: it
			// makes room for a batch before applying it and does not put an
			// eviction back when the batch then fails, so a load that reaches
			// this line on such a table has already cost the caller entries.
			// What keeps this line unreachable there is the per-shard test in
			// admitImage, which asks the same question the reservation asks and
			// asks it before a victim has been chosen. Nothing else does: the
			// whole-store bound is too loose to see a shard that is over its
			// share, which is how the caller came to be handed ErrCapacity by a
			// store the refusal had just taken entries out of.
			//
			// The error is the table's, not the reader's the caller supplied,
			// so it is not handed back as it came, which is what imageErr does
			// with anything it does not recognise. Damage and an invalid
			// argument keep the classes imageErr gives them; everything else
			// goes through [store.tableErr] as a failure of any other write's
			// does, which classifies a capacity refusal as imageErr would.
			if errors.Is(err, iqkvs.ErrCorrupt) || errors.Is(err, iqkvs.ErrInvalidArgument) {
				return s.imageErr(iqkvs.OpLoadImage, err)
			}
			return s.tableErr(iqkvs.OpLoadImage, err)
		}

		// Accumulated from what the batch did rather than stored as the number
		// of entries loaded. Storing it discarded the count of every key
		// created between the enumeration above and this line, and the count is
		// the count the bound is kept against, so the gate then let the store
		// past its bound. Measured before this was here: a store bounded at
		// five thousand, loaded with an image of four thousand while four
		// goroutines wrote to it, held five thousand five hundred and eight
		// entries by the time the gate refused anything at all.
		//
		// It is a movement and not a statement, and the bar above is what makes
		// the movement exact rather than merely close: nothing was created
		// while it was up, so the only difference between the store before and
		// the store after is what this batch did. Stating the image's size
		// instead would be exact only while the enumeration is complete, and
		// completeness is the fence's promise rather than the walk's.
		//
		// Moved by [engine.Result.PrevPresent], which is the physical view
		// itself, and not by PrevFound, which is what an operation can see. The
		// counter this feeds is the one [Config.MaxEntries] is kept against and
		// every other site moves it from the physical view; see
		// [store.entriesDelta]. Reading the visible one here was argued to be
		// the same answer because the batch ran at a time nothing could be
		// expired at, and that argument holds only while no deadline is
		// negative, which [Config.Clock] set to an instant before the epoch
		// makes reachable in one line. A load then counted a slot it had reused
		// as a slot it had taken, and the drift never came back: a store
		// bounded at eight, given a one key image saved by a store whose clock
		// read 1900, took four more keys after three loads where it had room
		// for seven.
		//
		// One movement rather than one per key: a load of a million entries
		// would otherwise be a million read-modify-writes of one word to say
		// what a single addition says.
		for _, r := range results {
			switch r.Action {
			case engine.ActionSet:
				if !r.PrevPresent {
					delta++
				}
			case engine.ActionDelete:
				if r.PrevPresent {
					delta--
				}
			case engine.ActionNone:
			}
		}
	}
	s.entries.moveBy(delta)

	// A load is the one thing that puts an entry whose deadline has already
	// passed into the store without any write path computing a deadline for it,
	// since the deadlines in an image are the ones it was saved with. Every
	// other conclusion a refusal draws about what has expired assumes
	// otherwise; see [store.reclaimGate].
	//
	// After the entries are in and not before. A look walking the shards while
	// this ran has seen the store without them, and reopening the gate before
	// they arrive leaves that look free to close it again over deadlines that
	// landed afterwards. Reopening here takes the look's mark away instead, so
	// its answer cannot land; see [store.closeReclaimGate].
	if carries {
		s.openReclaimGate()
	}

	// The load is not counted as sets and deletes. Those counters describe the
	// workload, and a replacement of the entire contents reported as a million
	// writes would make the observed read-write ratio meaningless for as long
	// as the process lives.
	return nil
}

// imageErr classifies a failure from the image machinery.
//
// Damage, a store too small for the image and a value the format cannot hold
// are the store's answers and are wrapped as such. Anything else came from the
// reader or the writer the caller supplied, and is returned as it is: a
// cancelled context or a broken pipe is not a corrupt image, and dressing it up
// as one would send a caller looking for a bad file.
func (s *store) imageErr(op iqkvs.Operation, err error) error {
	switch {
	case errors.Is(err, iqkvs.ErrCorrupt):
		return s.err(op, iqkvs.KindCorrupt, err)
	case errors.Is(err, iqkvs.ErrCapacity):
		return s.err(op, iqkvs.KindCapacity, err)
	case errors.Is(err, iqkvs.ErrInvalidArgument):
		return s.err(op, iqkvs.KindInvalid, err)
	default:
		return err
	}
}
