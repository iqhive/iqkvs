package memory_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// mapsImages lists the platforms whose LoadImageFile reads through a memory
// map, which is the build constraint on imagefile_mmap.go.
var mapsImages = []string{"linux", "darwin", "freebsd", "netbsd", "openbsd", "dragonfly"}

// imageFile saves a store of a few entries, one with an expiry, to a file.
func imageFile(t *testing.T, clock *kvtest.Clock) (string, map[string]string) {
	t.Helper()
	src := memory.NewReadMostly(imageConfig(clock))
	defer func() { _ = src.Close() }()
	ctx := testutil.CleanupContext(t)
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

// A file loads to what the reader path loads, through the source the platform
// has, and a store opened this way is an ordinary store afterwards.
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
			source, err := st.LoadImageFile(testutil.CleanupContext(t), path)
			if err != nil {
				t.Fatal(err)
			}
			wantSource := memory.ImageSourceHeap
			if slices.Contains(mapsImages, runtime.GOOS) {
				wantSource = memory.ImageSourceMapped
			}
			if source != wantSource {
				t.Errorf("the file was read as %v on %s, want %v", source, runtime.GOOS, wantSource)
			}
			for k, v := range want {
				got, found, err := st.Get(testutil.CleanupContext(t), k)
				if err != nil || !found || string(got) != v {
					t.Errorf("%s loaded as %d bytes, found=%v, err=%v", k, len(got), found, err)
				}
			}
		})
	}
}

// The map is released when the load returns, so everything the store holds
// must be its own; and a write to the store afterwards must reach the store and
// never the file, which a private read-only map guarantees and this checks.
func TestAWriteAfterALoadLeavesTheFileAlone(t *testing.T) {
	clock := kvtest.NewClock()
	path, want := imageFile(t, clock)
	before := fileHash(t, path)

	st := memory.NewReadMostly(imageConfig(clock))
	defer func() { _ = st.Close() }()
	ctx := testutil.CleanupContext(t)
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
	ctx := testutil.CleanupContext(t)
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
