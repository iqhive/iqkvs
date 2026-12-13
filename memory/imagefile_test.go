package memory_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// imageFile saves a store of a few entries, one with an expiry, to a file.
func imageFile(t *testing.T, clock *kvtest.Clock) (string, map[string]string) {
	t.Helper()
	src := memory.NewReadMostly(imageConfig(clock))
	defer func() { _ = src.Close() }()
	ctx := t.Context()
	want := map[string]string{"a": "alpha", "b": "", "c": string(bytes.Repeat([]byte{0xff}, 4096))}
	for k, v := range want {
		if err := src.SetString(ctx, k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.SetTTL(ctx, "ttl", []byte("soon"), time.Hour); err != nil {
		t.Fatal(err)
	}
	want["ttl"] = "soon"
	var buf bytes.Buffer
	if err := src.SaveImage(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "store.image")
	if err := os.WriteFile(path, buf.Bytes(), 0o400); err != nil {
		t.Fatal(err)
	}
	return path, want
}

func fileHash(t *testing.T, path string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(b)
}

// A file loads to what the reader path loads, and a store opened this way is an ordinary store afterwards.
func TestLoadImageFileMatchesLoadImage(t *testing.T) {
	clock := kvtest.NewClock()
	path, want := imageFile(t, clock)
	for name, st := range map[string]interface {
		iqkvs.Store
		Close() error
		LoadImageFile(ctx context.Context, path string) (memory.ImageSource, error)
	}{
		"ReadMostly": memory.NewReadMostly(imageConfig(clock)),
		"Balanced":   memory.NewBalanced(imageConfig(clock)),
	} {
		t.Run(name, func(t *testing.T) {
			defer func() { _ = st.Close() }()
			source, err := st.LoadImageFile(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			if source != memory.ImageSourceHeap {
				t.Errorf("the file was read as %v, want %v", source, memory.ImageSourceHeap)
			}
			for k, v := range want {
				got, found, err := st.Get(t.Context(), k)
				if err != nil || !found || string(got) != v {
					t.Errorf("%s loaded as %d bytes, found=%v, err=%v", k, len(got), found, err)
				}
			}
		})
	}
}

// A write to the store after a load must reach the store and never the file it
// was loaded from.
func TestAWriteAfterALoadLeavesTheFileAlone(t *testing.T) {
	clock := kvtest.NewClock()
	path, want := imageFile(t, clock)
	before := fileHash(t, path)

	st := memory.NewReadMostly(imageConfig(clock))
	defer func() { _ = st.Close() }()
	ctx := t.Context()
	if _, err := st.LoadImageFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	for k := range want {
		if err := st.Set(ctx, k, []byte("overwritten")); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Append(ctx, "c", nil); err != nil {
		t.Fatal(err)
	}
	if fileHash(t, path) != before {
		t.Fatal("writing to a store loaded from a file changed the file")
	}
	if got, _, _ := st.Get(ctx, "b"); string(got) != "overwritten" {
		t.Errorf("a write after the load read back as %q", got)
	}
}

// A damaged file is corrupt and changes nothing; a file that is not there is
// the operating system's error and not a statement about any image.
func TestAFileThatIsNotAnImage(t *testing.T) {
	clock := kvtest.NewClock()
	path, _ := imageFile(t, clock)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	st := memory.NewReadMostly(imageConfig(clock))
	defer func() { _ = st.Close() }()
	ctx := t.Context()
	if err := st.SetString(ctx, "kept", "value"); err != nil {
		t.Fatal(err)
	}
	before := contentsOf(t, st)

	for name, data := range map[string][]byte{
		"empty":     {},
		"truncated": good[:len(good)-7],
		"flipped":   append(bytes.Clone(good[:len(good)-1]), good[len(good)-1]^1),
	} {
		p := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := st.LoadImageFile(ctx, p); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s loaded with %v, want ErrCorrupt", name, err)
		}
		if after := contentsOf(t, st); !maps.Equal(after, before) {
			t.Errorf("%s changed the store", name)
		}
	}
	_, err = st.LoadImageFile(ctx, filepath.Join(t.TempDir(), "absent"))
	if err == nil || errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a missing file loaded with %v, want the operating system's error", err)
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the missing file's own error is not in the chain: %v", err)
	}
}

// Another program truncating or overwriting the file in place, at each point
// of a load where it could do harm. Loading the file through a memory map, a
// truncation killed the process at any of them, and an overwrite after the
// checksum was loaded unchecked.
func TestAFileRewrittenDuringALoadIsRefusedOrLoadedWhole(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park a load while its file is rewritten")
	}
	for _, tc := range []struct {
		site   string
		loaded bool
	}{
		{site: "image.header"},
		{site: "image.read", loaded: true},
		{site: "image.checked", loaded: true},
	} {
		for name, rewrite := range map[string]func(path string, size int) error{
			"truncated":   func(path string, _ int) error { return os.Truncate(path, 0) },
			"cut short":   func(path string, size int) error { return os.Truncate(path, int64(size-1)) },
			"overwritten": func(path string, size int) error { return overwrite(path, bytes.Repeat([]byte{0xa5}, size)) },
		} {
			t.Run(tc.site+"/"+name, func(t *testing.T) {
				clock := kvtest.NewClock()
				path, want := imageFile(t, clock)
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o600); err != nil {
					t.Fatal(err)
				}
				st := newImageStore(t, imageConfig(clock))
				if err := st.SetString(t.Context(), "kept", "value"); err != nil {
					t.Fatal(err)
				}
				before := contentsOf(t, st)

				park := testhook.NewBarrier(tc.site)
				defer park.Close()
				loaded := make(chan error, 1)
				go func() {
					_, err := st.LoadImageFile(t.Context(), path)
					loaded <- err
				}()
				park.Wait(1)
				if err := rewrite(path, int(info.Size())); err != nil {
					t.Fatal(err)
				}
				park.Release()
				err = <-loaded

				if tc.loaded {
					if err != nil {
						t.Fatalf("an image already read was refused: %v", err)
					}
					if got := contentsOf(t, st); !maps.Equal(got, want) {
						t.Errorf("the store holds %d entries that are not the image's %d", len(got), len(want))
					}
					return
				}
				if !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Errorf("the load returned %v, want ErrCorrupt", err)
				}
				if after := contentsOf(t, st); !maps.Equal(after, before) {
					t.Error("a refused load changed the store")
				}
			})
		}
	}
}

// The same property in the default build, which has no hooks to park a load
// on: whatever a load racing a rewrite of its file finds, it either loads the
// image or refuses it and leaves the store alone.
func TestALoadRacingARewriteOfItsFile(t *testing.T) {
	ctx := t.Context()
	src := newImageStore(t, memory.Config{})
	for i := range 64 {
		if err := src.SetString(ctx, strconv.Itoa(i), strings.Repeat("v", 8192)); err != nil {
			t.Fatal(err)
		}
	}
	img := saveImage(t, src)
	want := contentsOf(t, src)
	path := filepath.Join(t.TempDir(), "store.image")
	if err := os.WriteFile(path, img, 0o600); err != nil {
		t.Fatal(err)
	}

	stop, rewritten := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				rewritten <- nil
				return
			default:
			}
			// In place, as a save through os.Create is, and in two halves
			// with a wait between them so that a load meets the first alone
			// on a file system that makes one write atomic.
			if err := os.WriteFile(path, img[:len(img)/2], 0o600); err != nil {
				rewritten <- err
				return
			}
			time.Sleep(time.Millisecond)
			if err := os.WriteFile(path, img, 0o600); err != nil {
				rewritten <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	defer func() {
		close(stop)
		if err := <-rewritten; err != nil {
			t.Error(err)
		}
	}()

	refused := 0
	for attempt := 0; attempt < 2000 && refused < 20; attempt++ {
		st := memory.NewReadMostly(memory.Config{})
		_, err := st.LoadImageFile(ctx, path)
		got := contentsOf(t, st)
		if cerr := st.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		switch {
		case err == nil:
			if !maps.Equal(got, want) {
				t.Fatalf("a load that succeeded left %d entries that are not the image's %d", len(got), len(want))
			}
		case !errors.Is(err, iqkvs.ErrCorrupt):
			t.Fatalf("the load returned %v, want ErrCorrupt", err)
		default:
			refused++
			if len(got) != 0 {
				t.Fatalf("a refused load left %d entries behind", len(got))
			}
		}
	}
	if refused == 0 {
		t.Error("no load met a half-written file, so nothing here was tested")
	}
}

// overwrite replaces a file's bytes without truncating it first.
func overwrite(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	return f.Close()
}

// A header is checked before its payload is read, so that a path naming some
// other large file does not cost that file's size in memory. The file here is
// sparse and larger than a test could hold.
func TestALargeFileThatIsNotAnImageIsNotRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-an-image")
	if err := os.WriteFile(path, []byte("something else"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 1<<42); err != nil {
		t.Skipf("this file system has no sparse file of that size: %v", err)
	}
	st := newImageStore(t, memory.Config{})
	if _, err := st.LoadImageFile(t.Context(), path); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("the load returned %v, want ErrCorrupt", err)
	}
}
