package memory_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// Each way a file can be read has a name, and a value that is not one of them
// is named as nothing having been read.
func TestImageSourceNames(t *testing.T) {
	for source, want := range map[memory.ImageSource]string{
		memory.ImageSourceNone:   "none",
		memory.ImageSourceHeap:   "heap",
		memory.ImageSourceMapped: "mapped",
		memory.ImageSource(200):  "none",
	} {
		if got := source.String(); got != want {
			t.Errorf("ImageSource(%d) is named %q, want %q", uint8(source), got, want)
		}
	}
}

// An image that names one key twice is damage, because no store holds a key
// twice and so no writer produces one. It is refused as corrupt, whole, and
// the store is left as it was, rather than loading whichever of the two came
// last.
func TestAnImageNamingOneKeyTwiceIsRefused(t *testing.T) {
	clock := kvtest.NewClock()
	// One key and two values, and two records naming the same key:
	//
	//	offset 1  length 5  the key
	//	offset 6  length 5  the first value
	//	offset 11 length 6  the second value
	const content = "\x00alphafirstsecond"
	payload := make([]byte, 0, len(content)+2*32)
	payload = append(payload, content...)
	payload = append(payload, imageRecord(1, 5, 6, 5, 7, 0)...)
	payload = append(payload, imageRecord(1, 5, 11, 6, 8, 0)...)

	target := newImageStore(t, imageConfig(clock))
	if err := target.SetString(testutil.CleanupContext(t), "kept", "value"); err != nil {
		t.Fatal(err)
	}
	before := contentsOf(t, target)

	err := target.LoadImage(testutil.CleanupContext(t), bytes.NewReader(imageWithHeader(t, payload, 2)))
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindCorrupt || !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("an image naming one key twice loaded with %v, want a corrupt-image error", err)
	}
	if after := contentsOf(t, target); !maps.Equal(after, before) {
		t.Error("the refused image changed the store")
	}
}

// failingWriter refuses every write after the first okWrites.
type failingWriter struct {
	okWrites int
	writes   int
	wrote    bytes.Buffer
}

var errWriteFailed = errors.New("the writer failed")

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.writes >= w.okWrites {
		return 0, errWriteFailed
	}
	w.writes++
	return w.wrote.Write(p)
}

// A save whose writer fails reports the writer's own error, whichever of the
// two parts of the image it failed on, rather than dressing it up as damage.
func TestASaveReportsItsWritersFailure(t *testing.T) {
	src := newImageStore(t, imageConfig(kvtest.NewClock()))
	if err := src.SetString(testutil.CleanupContext(t), "k", "v"); err != nil {
		t.Fatal(err)
	}
	for part, okWrites := range map[string]int{"header": 0, "payload": 1} {
		t.Run(part, func(t *testing.T) {
			w := &failingWriter{okWrites: okWrites}
			err := src.SaveImage(testutil.CleanupContext(t), w)
			if !errors.Is(err, errWriteFailed) {
				t.Errorf("a save whose writer failed on the %s returned %v, want the writer's error", part, err)
			}
			if errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("a writer's failure was reported as a corrupt image: %v", err)
			}
		})
	}
}

// cancelledAfter is a context whose Err reports nothing for its first n calls
// and cancellation after that, which is a context cancelled at an exact point
// in an operation rather than at whatever point a timer lands on.
type cancelledAfter struct {
	context.Context
	n     int32
	calls atomic.Int32
}

func (c *cancelledAfter) Err() error {
	if c.calls.Add(1) > c.n {
		return context.Canceled
	}
	return nil
}

// A save whose context is cancelled while it walks the store stops, reports
// the cancellation, and writes nothing: an image of part of a store written as
// if it were the whole of one would load as the whole of one.
func TestASaveCancelledWhileItWalksWritesNothing(t *testing.T) {
	src := newImageStore(t, imageConfig(kvtest.NewClock()))
	for _, k := range []string{"a", "b", "c"} {
		if err := src.SetString(testutil.CleanupContext(t), k, "v"); err != nil {
			t.Fatal(err)
		}
	}
	// The first call is the check every operation makes on the way in, and
	// the walk makes the second.
	ctx := &cancelledAfter{Context: context.Background(), n: 1}
	var out bytes.Buffer
	err := src.SaveImage(ctx, &out)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a save cancelled during its walk returned %v, want context.Canceled", err)
	}
	if ctx.calls.Load() < 2 {
		t.Errorf("the save asked its context %d times, so it was never cancelled during the walk", ctx.calls.Load())
	}
	if out.Len() != 0 {
		t.Errorf("a cancelled save wrote %d bytes", out.Len())
	}
}

// A load refuses a closed store before it reads anything, and a path that
// names a directory is refused with the file system's own error rather than
// as a corrupt image, leaving the store as it was.
func TestLoadImageFileRefusesWhatItCannotRead(t *testing.T) {
	clock := kvtest.NewClock()
	path, _ := imageFile(t, clock)

	st := newImageStore(t, imageConfig(clock))
	if err := st.SetString(testutil.CleanupContext(t), "kept", "value"); err != nil {
		t.Fatal(err)
	}
	before := contentsOf(t, st)

	source, err := st.LoadImageFile(testutil.CleanupContext(t), t.TempDir())
	if err == nil || errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("loading a directory returned %v, want the file system's error", err)
	}
	if source != memory.ImageSourceNone {
		t.Errorf("a load that read nothing reported reading through %v", source)
	}
	if after := contentsOf(t, st); !maps.Equal(after, before) {
		t.Error("loading a directory changed the store")
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	source, err = st.LoadImageFile(testutil.CleanupContext(t), path)
	if !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("loading an image into a closed store returned %v, want ErrClosed", err)
	}
	if source != memory.ImageSourceNone {
		t.Errorf("a load refused before it read anything reported reading through %v", source)
	}
}
