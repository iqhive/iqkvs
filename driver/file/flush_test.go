package file

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
)

// recorder stands in for syncDir and records what it was asked to flush. It is
// the only way to see a flush: nothing read back from a filesystem that is
// still running shows whether one happened.
type recorder struct {
	dirs []string
	fail error
}

func (r *recorder) flush(dir string) error {
	r.dirs = append(r.dirs, dir)
	return r.fail
}

func (r *recorder) take() []string {
	dirs := r.dirs
	r.dirs = nil
	slices.Sort(dirs)
	return dirs
}

func openRecorded(t *testing.T, sync bool) (*Store, *recorder) {
	t.Helper()
	s, err := Open(t.Context(), Config{Dir: t.TempDir(), Sync: &sync})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	r := &recorder{}
	s.flushDir = r.flush
	return s, r
}

// dirsOf returns the directories the keys are in, each once.
func dirsOf(s *Store, keys ...string) []string {
	dirs := make([]string, 0, len(keys))
	for _, key := range keys {
		_, dir := s.pathFor(key)
		dirs = append(dirs, dir)
	}
	slices.Sort(dirs)
	return slices.Compact(dirs)
}

// sameDir returns keys that share one directory, and one that is elsewhere.
func sameDir(t *testing.T, s *Store) (together []string, apart string) {
	t.Helper()
	byDir := map[string]string{}
	for i := range 1 << 16 {
		key := string(rune('a'+i%26)) + string(rune(0x4e00+i/26))
		_, dir := s.pathFor(key)
		if first, ok := byDir[dir]; ok {
			return []string{first, key}, "elsewhere"
		}
		byDir[dir] = key
	}
	t.Fatal("no two keys share a directory")
	return nil, ""
}

func set(t *testing.T, s *Store, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if err := s.Set(t.Context(), key, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
}

type removal struct {
	name string
	run  func(context.Context, *Store, []string) error
}

func removalsUnderTest() []removal {
	return []removal{
		{"Delete", func(ctx context.Context, s *Store, keys []string) error {
			for _, key := range keys {
				if err := s.Delete(ctx, key); err != nil {
					return err
				}
			}
			return nil
		}},
		{"CompareAndDelete", func(ctx context.Context, s *Store, keys []string) error {
			for _, key := range keys {
				v, _, err := s.GetVersioned(ctx, key)
				if err != nil {
					return err
				}
				if _, err := s.CompareAndDelete(ctx, key, v.Version); err != nil {
					return err
				}
			}
			return nil
		}},
		{"DeleteMany", func(ctx context.Context, s *Store, keys []string) error { return s.DeleteMany(ctx, keys) }},
		{"DeletePrefix", func(ctx context.Context, s *Store, _ []string) error { return s.DeletePrefix(ctx, "") }},
		{"Clear", func(ctx context.Context, s *Store, _ []string) error { return s.Clear(ctx) }},
	}
}

// A deletion that returned has flushed the directory the file left, once for
// each directory however many keys a batch removed from it.
func TestADeletionIsFlushed(t *testing.T) {
	for _, r := range removalsUnderTest() {
		t.Run(r.name, func(t *testing.T) {
			s, rec := openRecorded(t, true)
			together, apart := sameDir(t, s)
			keys := slices.Concat(together, []string{apart})
			set(t, s, keys...)
			rec.take()
			if err := r.run(t.Context(), s, keys); err != nil {
				t.Fatal(err)
			}
			got := rec.take()
			want := dirsOf(s, keys...)
			if r.name == "Delete" || r.name == "CompareAndDelete" {
				got = slices.Compact(got)
			}
			if !slices.Equal(got, want) {
				t.Errorf("flushed %v, want %v", got, want)
			}
			if err := s.Delete(t.Context(), "never there"); err != nil || len(rec.take()) != 0 {
				t.Errorf("deleting an absent key flushed something or failed: %v", err)
			}

			s, rec = openRecorded(t, false)
			set(t, s, keys...)
			if err := r.run(t.Context(), s, keys); err != nil {
				t.Fatal(err)
			}
			if got := rec.take(); len(got) != 0 {
				t.Errorf("with Sync off, flushed %v", got)
			}
		})
	}
}

// A deletion whose flush failed has removed the file and cannot say the removal
// will last, so it is ambiguous, at the position of every key it covers.
func TestAFailedFlushLeavesADeletionInDoubt(t *testing.T) {
	for _, r := range removalsUnderTest() {
		t.Run(r.name, func(t *testing.T) {
			s, rec := openRecorded(t, true)
			keys, _ := sameDir(t, s)
			set(t, s, keys...)
			rec.fail = errors.New("the disk said no")
			err := r.run(t.Context(), s, keys)
			if !errors.Is(err, rec.fail) || !iqkvs.IsAmbiguous(err) {
				t.Errorf("a failed flush returned %v, ambiguous %v", err, iqkvs.IsAmbiguous(err))
			}
			var be *iqkvs.BatchError
			if r.name == "DeleteMany" && (!errors.As(err, &be) || !slices.Equal(be.Indexes, []int{0, 1})) {
				t.Errorf("a failed flush of two keys' directory returned %v", err)
			}
		})
	}
}

// A write is in doubt the same way once its file is in place.
func TestAFailedFlushLeavesAWriteInDoubt(t *testing.T) {
	s, rec := openRecorded(t, true)
	set(t, s, "k")
	rec.fail = errors.New("the disk said no")
	if err := s.Set(t.Context(), "k", []byte("v")); !errors.Is(err, rec.fail) || !iqkvs.IsAmbiguous(err) {
		t.Errorf("a failed flush returned %v, ambiguous %v", err, iqkvs.IsAmbiguous(err))
	}
}

// A key a batch refuses does not cost the keys it removed their flush.
func TestABatchWithABadKeyFlushesWhatItRemoved(t *testing.T) {
	s, rec := openRecorded(t, true)
	set(t, s, "a", "b")
	rec.take()
	err := s.DeleteMany(t.Context(), []string{"a", string(make([]byte, 1<<20)), "b"})
	var be *iqkvs.BatchError
	if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{1}) {
		t.Fatalf("a batch with one bad key returned %v", err)
	}
	if got, want := rec.take(), dirsOf(s, "a", "b"); !slices.Equal(got, want) {
		t.Errorf("flushed %v, want %v", got, want)
	}
}

// The first write into a new directory flushes the parent of each directory it
// created as well as the directory the file is in. A later write there creates
// nothing and flushes its own directory alone.
func TestANewDirectoryIsFlushedIntoItsParent(t *testing.T) {
	s, rec := openRecorded(t, true)
	set(t, s, "k")
	leaf := dirsOf(s, "k")[0]
	if got, want := rec.take(), []string{s.dir, filepath.Dir(leaf), leaf}; !slices.Equal(got, want) {
		t.Errorf("the first write flushed %v, want %v", got, want)
	}
	set(t, s, "k")
	if got := rec.take(); !slices.Equal(got, []string{leaf}) {
		t.Errorf("a second write flushed %v, want %v", got, leaf)
	}
}

// A write that could not flush a new directory's parent is refused before it
// writes the value, and leaves no directory for the next write to mistake for a
// durable one.
func TestANewDirectoryThatIsNotFlushedIsRemoved(t *testing.T) {
	s, rec := openRecorded(t, true)
	rec.fail = errors.New("the disk said no")
	err := s.Set(t.Context(), "k", []byte("v"))
	if !errors.Is(err, rec.fail) || iqkvs.IsAmbiguous(err) {
		t.Errorf("a write whose directory was not flushed returned %v, ambiguous %v", err, iqkvs.IsAmbiguous(err))
	}
	top := filepath.Dir(dirsOf(s, "k")[0])
	if _, err := os.Stat(top); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the directory that was not flushed is still there: %v", err)
	}
	rec.fail = nil
	rec.take()
	set(t, s, "k")
	if got := rec.take(); len(got) != 3 {
		t.Errorf("the write after it flushed %v, want three directories", got)
	}
}

// Open's own directory is made the same way, so a store is not lost whole with
// the entry that names it.
func TestMakeDirFlushesOnlyParentsOfWhatItCreated(t *testing.T) {
	root := t.TempDir()
	rec := &recorder{}
	if err := makeDir(filepath.Join(root, "a", "b"), 0o700, rec.flush); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.take(), []string{root, filepath.Join(root, "a")}; !slices.Equal(got, want) {
		t.Errorf("flushed %v, want %v", got, want)
	}
	if err := makeDir(filepath.Join(root, "a", "b"), 0o700, rec.flush); err != nil || len(rec.take()) != 0 {
		t.Errorf("a directory already there was flushed or refused: %v", err)
	}
}
