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
// hold: an entry count beyond [Config.MaxEntries], or a key or value beyond the
// configured limits, is refused before the swap rather than evicted or
// truncated during it, because refusing is the only answer that keeps a load
// all or nothing when the machine reading the image is configured more tightly
// than the machine that wrote it.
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
// the swap survives the load.
func (s *store) LoadImage(ctx context.Context, r io.Reader) error {
	if err := s.check(ctx, iqkvs.OpLoadImage); err != nil {
		return err
	}

	payload, head, err := arena.ReadImage(r)
	if err != nil {
		return s.imageErr(iqkvs.OpLoadImage, err)
	}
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
	if snapshotter, ok := s.table.(engine.Snapshotter); ok {
		view := snapshotter.Snapshot()
		view.Range(now, visit)
		view.Release()
	} else {
		s.table.Range(now, visit)
	}
	if aborted != nil {
		return nil, aborted
	}
	return out, nil
}

// buildImagePayload packs the entries into an arena: keys and values first,
// then the fixed-width index that names them.
func buildImagePayload(entries []imageEntry) (*arena.Arena, error) {
	size := len(entries) * imageRecordSize
	for _, e := range entries {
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

	count := head.Entries
	for i := uint64(0); i < count; i++ {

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

		index[key] = struct{}{}
		entries = append(entries, imageEntry{
			key: key,
			rec: engine.Record{
				Val: value,
				Ver: binary.BigEndian.Uint64(record[imageRecVer:imageRecExp]),
				//nolint:gosec // the expiry travelled as its bits and is a signed instant again here
				Exp: int64(binary.BigEndian.Uint64(record[imageRecExp:])),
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

// admitImage refuses an image this store's configuration cannot hold, before
// anything has been replaced.
func (s *store) admitImage(entries []imageEntry) error {
	if s.cfg.MaxEntries > 0 && int64(len(entries)) > s.cfg.MaxEntries {
		s.rejected.Add(1)
		return s.err(iqkvs.OpLoadImage, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	}
	for _, e := range entries {
		if err := s.validateString(iqkvs.OpLoadImage, e.key, e.rec.Val); err != nil {
			return err
		}
	}
	return nil
}

// replaceWithImage swaps the store's contents for the image's, in one batch.
func (s *store) replaceWithImage(entries []imageEntry, index map[string]struct{}) error {
	for _, e := range entries {
		if e.rec.Exp != 0 {
			// Before the swap, not after: until this is set the read path
			// passes a zero time to the table, and an expired entry from the
			// image would be visible until the first expiring write arrived.
			s.markExpiryInUse()
			break
		}
	}

	// The removals are enumerated with a zero time, which makes every expiry
	// comparison false, so this sees what is physically in the table rather
	// than what an operation can see. An entry whose expiry has passed and
	// which no sweep has reached is invisible either way, and it is still
	// occupying space that a load is supposed to reclaim.
	keys := make([]string, 0, len(entries))
	s.table.Range(0, func(key string, _ engine.Record) bool {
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

	if len(keys) > 0 {
		hashes := make([]uint64, len(keys))
		for i, k := range keys {
			hashes[i] = s.table.Hash(k)
		}
		_, err := s.table.UpdateMany(hashes, keys, s.nowIfNeeded(),
			func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
				if i < removals {
					return engine.Record{}, engine.ActionDelete, nil
				}
				return entries[i-removals].rec, engine.ActionSet, nil
			}, true)
		if err != nil {
			// An atomic batch that failed applied nothing, so the store is
			// still exactly what it was and no reset is due.
			return s.imageErr(iqkvs.OpLoadImage, err)
		}
	}

	// Stored rather than accumulated from the batch's results: a load defines
	// the whole content, so the count is the number of entries loaded, and
	// deriving it from per-key results would have to reason about entries that
	// were physically present but expired. Clear does the same for the same
	// reason.
	s.entries.Store(int64(len(entries)))

	// The load is not counted as sets and deletes. Those counters describe the
	// workload, and a replacement of the entire contents reported as a million
	// writes would make the observed read-write ratio meaningless for as long
	// as the process lives.
	s.hub.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: time.Unix(0, s.clock.NowNanos())})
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
