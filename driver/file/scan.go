package file

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Scan enumerates entries.
//
// The walk is over directory listings, so the order is the order of the
// digests. Config.Ordered makes it deterministic between runs by sorting each
// listing; it is still not key order, and the descriptor says so.
//
// An expired entry is skipped, and a file that fails to decode stops the
// enumeration with [iqkvs.ErrCorrupt] rather than being passed over: silently
// skipping a corrupt file is how a backup ends up missing a key nobody noticed.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, func(rec record) bool {
			entry := iqkvs.ScanEntry{Key: rec.key, Version: versionOf(rec)}
			if o.Values {
				entry.Value = slices.Clip(rec.value)
			}
			return yield(entry, nil)
		}, func(_ string, err error) bool { return yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		o.Values = false
		s.walk(ctx, o, func(rec record) bool { return yield(rec.key, nil) },
			func(_ string, err error) bool { return yield("", err) })
	}
}

// checkScan rejects an enumeration this store cannot perform.
//
// A limit is required unless the caller sets Unbounded, and an option the store
// cannot honour is refused rather than ignored, because a reverse scan silently
// run forwards returns results that look right and are not.
func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if o.Limit <= 0 && !o.Unbounded {
		return driverutil.Invalid(iqkvs.OpScan, driverName,
			fmt.Errorf("%w: file: Scan needs a positive Limit, or Unbounded set deliberately",
				iqkvs.ErrInvalidArgument))
	}
	if o.Direction == iqkvs.Reverse {
		return unsupportedScan("a reverse enumeration", "the order is over digests, not keys")
	}
	if o.Start != "" || o.End != "" {
		return unsupportedScan("range bounds", "the order is over digests, not keys")
	}
	if o.Consistent {
		return unsupportedScan("a consistent enumeration",
			"the walk reads the filesystem as it goes and observes no single point in time")
	}
	if o.Cursor != "" {
		return unsupportedScan("resuming from a cursor", "the walk has no stable position")
	}
	return nil
}

func unsupportedScan(what, why string) error {
	return fmt.Errorf("%w: file: %s is not available because %s",
		driverutil.Unsupported(iqkvs.OpScan, driverName), what, why)
}

// walk visits every stored record, applying the prefix filter and the limit.
//
// It is shared by Scan, Keys, Len, Bytes, DeletePrefix and Sweep, so that there
// is one implementation of what counts as a data file and one of how expiry is
// applied during a walk.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions,
	visit func(record) bool, fail func(string, error) bool,
) {
	yielded := 0
	// A slice used as a stack, so the walk is iterative: three levels of
	// fan-out is shallow, but the same code sweeps a directory a person has
	// nested by hand.
	dirs := []string{s.dir}

	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		if err := ctx.Err(); err != nil {
			fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
			return
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				// A directory removed while the walk was running holds nothing
				// this enumeration promised to return.
				continue
			}
			fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
			return
		}
		if s.cfg.Ordered {
			sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		}

		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, name))
				continue
			}
			if isReservedName(name) || !isDataFile(name) {
				continue
			}

			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					// Deleted between the listing and the read. The descriptor
					// declares that a walk may miss a key.
					continue
				}
				fail("", driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
				return
			}

			rec, err := decode(raw)
			if err != nil {
				fail("", driverutil.Wrap(iqkvs.OpScan, driverName,
					fmt.Errorf("%w (%s)", err, filepath.Join(dir, name)),
					driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}))
				return
			}
			if s.expired(rec) {
				continue
			}
			if o.Prefix != "" && !strings.HasPrefix(rec.key, o.Prefix) {
				continue
			}

			if !visit(rec) {
				return
			}
			yielded++
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
		}
	}
}

// Len returns the number of live entries.
//
// It walks the whole directory tree. The count is exact at the moment each file
// was read and, on a store being written to concurrently, describes no single
// moment. That is what CapExactLen means here: exact rather than sampled, not
// atomic.
func (s *Store) Len(ctx context.Context) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, "")
	return n, err
}

// Bytes returns the total size of the stored values.
//
// It is the length of the values, not the space the files occupy: a filesystem
// rounds every file up to a block, and reporting that would make Bytes a
// property of the filesystem rather than of the data.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	_, b, err := s.measure(ctx, iqkvs.OpBytes, "")
	return b, err
}

// LenPrefix counts the entries under a prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	n, _, err := s.measure(ctx, iqkvs.OpLen, prefix)
	return n, err
}

func (s *Store) measure(ctx context.Context, op iqkvs.Operation, prefix string) (entries, bytes int64, err error) {
	if err := s.check(ctx, op); err != nil {
		return 0, 0, err
	}
	var failure error
	s.walk(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true},
		func(rec record) bool {
			entries++
			bytes += int64(len(rec.value))
			return true
		},
		func(_ string, e error) bool { failure = e; return false })
	if failure != nil {
		return 0, 0, failure
	}
	return entries, bytes, nil
}

// DeletePrefix removes every key beginning with prefix.
//
// It is not atomic: it walks and deletes, and a failure part way through leaves
// what it has already removed removed. The descriptor's SingleKey atomicity
// says so.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	return s.deleteMatching(ctx, func(rec record) bool {
		return prefix == "" || strings.HasPrefix(rec.key, prefix)
	})
}

// Clear removes everything this store holds.
//
// It removes only files it recognises as its own, under its own directory, and
// leaves the manifest and the lock. A directory that also holds something a
// person put there keeps it.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	return s.deleteMatching(ctx, func(record) bool { return true })
}

// deleteMatching collects the keys to remove and then removes them.
//
// Collecting first means the walk is not deleting entries out from under
// itself, which on some filesystems causes a listing to skip entries it has
// not yet returned.
func (s *Store) deleteMatching(ctx context.Context, match func(record) bool) error {
	var keys []string
	var failure error
	s.walk(ctx, iqkvs.ScanOptions{Unbounded: true},
		func(rec record) bool {
			if match(rec) {
				keys = append(keys, rec.key)
			}
			return true
		},
		func(_ string, e error) bool { failure = e; return false })
	if failure != nil {
		return failure
	}

	errs := make([]error, len(keys))
	removed := removals{}
	for i, key := range keys {
		ok, err := s.deleteWith(ctx, key, s.unlinkFile)
		if err != nil {
			errs[i] = err
			break
		}
		if ok {
			removed.add(s, key, i)
		}
	}
	// A deletion that stopped part way still owes the keys it removed their
	// flush, because what it has removed stays removed.
	s.flushRemovals(iqkvs.OpDelete, removed, errs)
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// removals holds, for each directory a batch removed files from, the positions
// of the keys it removed there, so that a directory is flushed once however many
// of its keys went.
type removals map[string][]int

func (r removals) add(s *Store, key string, position int) {
	_, dir := s.pathFor(key)
	r[dir] = append(r[dir], position)
}

// flushRemovals makes a batch's removals durable. A directory that could not be
// flushed fails every key removed from it, at the key's position.
func (s *Store) flushRemovals(op iqkvs.Operation, removed removals, errs []error) {
	if !s.cfg.syncing() {
		return
	}
	for dir, positions := range removed {
		err := s.flushDir(dir)
		if err == nil {
			continue
		}
		wrapped := unflushed(op, err)
		for _, i := range positions {
			errs[i] = wrapped
		}
	}
}

// Sweep removes the files of keys whose expiry has passed.
//
// Expiry is enforced on read, so a swept store and an unswept one behave
// identically; what a sweep reclaims is disk space. Nothing calls it on a
// timer, because a storage library that starts a goroutine nobody asked for is
// a storage library that shows up in a leak check.
func (s *Store) Sweep(ctx context.Context) (int, error) {
	if err := s.checkWrite(ctx, iqkvs.OpDelete); err != nil {
		return 0, err
	}

	var expired []string
	var failure error
	// The walk itself skips expired entries, so the sweep looks for them
	// directly rather than through it.
	s.walkRaw(ctx, func(path string, rec record) bool {
		if rec.expiresAt != 0 && s.now().Unix() >= rec.expiresAt {
			expired = append(expired, rec.key)
		}
		return true
	}, func(err error) { failure = err })
	if failure != nil {
		return 0, failure
	}

	removed := 0
	for _, key := range expired {
		mu := s.stripeFor(key)
		mu.Lock()
		rec, _, err := s.readFileRaw(key)
		// Only remove it if it is still expired: another goroutine may have
		// rewritten the key since the walk saw it.
		if err == nil && rec.expiresAt != 0 && s.now().Unix() >= rec.expiresAt {
			//
			// The removal is not flushed: a file a power cut brings back is
			// still expired, so no read returns it and the next sweep takes it.
			if ok, err := s.unlinkFile(iqkvs.OpDelete, key); err == nil && ok {
				removed++
			}
		}
		mu.Unlock()
	}
	return removed, nil
}

// walkRaw visits every decodable file including expired ones, reporting the
// path so that a caller can act on the file rather than on the key.
func (s *Store) walkRaw(ctx context.Context, visit func(string, record) bool, fail func(error)) {
	dirs := []string{s.dir}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		if err := ctx.Err(); err != nil {
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
			return
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
			return
		}
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, name))
				continue
			}
			if isReservedName(name) || !isDataFile(name) {
				continue
			}
			path := filepath.Join(dir, name)
			raw, err := os.ReadFile(path)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, true)))
				return
			}
			rec, err := decode(raw)
			if err != nil {
				// A sweep is maintenance, and maintenance that stops at the
				// first damaged file leaves the rest of the space unreclaimed.
				continue
			}
			if !visit(path, rec) {
				return
			}
		}
	}
}

// readFileRaw reads a key's record without applying expiry, for the sweep.
func (s *Store) readFileRaw(key string) (record, bool, error) {
	path, _ := s.pathFor(key)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return record{}, false, nil
		}
		return record{}, false, err
	}
	rec, err := decode(raw)
	if err != nil {
		return record{}, false, err
	}
	return rec, true, nil
}

// Flush makes sure earlier writes have reached the declared durability.
//
// With Sync on, every write and deletion already fsynced before it returned, so
// this has nothing left to do and says so by returning at once. With Sync off,
// it walks the directories and flushes them, which is the most a store can do
// for writes the operating system is still holding.
func (s *Store) Flush(ctx context.Context) error {
	if err := s.checkWrite(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	if s.cfg.syncing() {
		return nil
	}

	dirs := []string{s.dir}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]

		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return driverutil.Wrap(iqkvs.OpFlush, driverName, err, driverutil.Classify(err, true, true))
		}
		for _, e := range entries {
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(dir, e.Name()))
			}
		}
		if err := s.flushDir(dir); err != nil {
			return driverutil.Wrap(iqkvs.OpFlush, driverName, err, driverutil.Classify(err, true, true))
		}
	}
	return nil
}
