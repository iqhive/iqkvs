package memory_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"iter"
	"maps"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/arena"
)

// imageClock drives a store from a controllable clock, so that an expiry
// happens at the instant the test says and not at whatever the machine is
// doing.
type imageClock struct{ c *kvtest.Clock }

func (a imageClock) Now() time.Time { return a.c.Now() }

// imageConfig is the configuration these tests share.
//
// The sweep interval is an hour because several of these tests are about the
// difference between what an operation can see and what is physically in the
// table. A sweep running behind the test's back would remove the entries whose
// treatment is the thing under test.
func imageConfig(clock *kvtest.Clock) memory.Config {
	return memory.Config{
		Clock: imageClock{clock},
		Expiration: memory.ExpirationConfig{
			ClockResolution: -1,
			SweepInterval:   time.Hour,
		},
	}
}

func newImageStore(tb testing.TB, cfg memory.Config) *memory.ReadMostly {
	tb.Helper()
	s := memory.NewReadMostly(cfg)
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// imageStore is the part of a store these tests use, so that a test can ask the
// same question of an unbounded engine and of a cache without a second copy of
// itself. The bounded front ends are the only place the capacity refusal has
// anything to refuse, and they are a different concrete type.
type imageStore interface {
	Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error]
	SetString(ctx context.Context, key, value string) error
	Len(ctx context.Context) (int64, error)
	SaveImage(ctx context.Context, w io.Writer) error
	LoadImage(ctx context.Context, r io.Reader) error
	Stats() iqkvs.Stats
}

// contentsOf reads everything the store can show a caller, so that a test can
// state "unchanged" as one comparison rather than key by key.
func contentsOf(tb testing.TB, st imageStore) map[string]string {
	tb.Helper()
	out := map[string]string{}
	for e, err := range st.Scan(testutil.CleanupContext(tb), iqkvs.ScanOptions{Values: true, Unbounded: true}) {
		if err != nil {
			tb.Fatalf("scanning the store: %v", err)
		}
		out[e.Key] = string(e.Value)
	}
	return out
}

func saveImage(tb testing.TB, st imageStore) []byte {
	tb.Helper()
	var buf bytes.Buffer
	if err := st.SaveImage(testutil.CleanupContext(tb), &buf); err != nil {
		tb.Fatalf("saving an image: %v", err)
	}
	return buf.Bytes()
}

// The property: an image carries every entry a caller could see, including the
// awkward ones, and a load makes the target store hold those and nothing else.
// A warm restart that silently dropped the empty key, a binary key or an expiry
// would be worse than no warm restart at all, because nothing would report it.
func TestImageRoundTripCarriesEveryEntryAndNothingElse(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)
	source := newImageStore(t, imageConfig(clock))

	want := map[string]string{
		"":                  "the empty key",
		"binary\x00\xffkey": "\x00\xff\xfe binary value",
		"empty-value":       "",
	}
	for i := range 200 {
		want["key-"+strconv.Itoa(i)] = "value-" + strconv.Itoa(i)
	}
	for k, v := range want {
		if err := source.SetString(ctx, k, v); err != nil {
			t.Fatalf("populating the source: %v", err)
		}
	}
	if err := source.SetTTL(ctx, "expiring", []byte("still here"), time.Hour); err != nil {
		t.Fatal(err)
	}
	want["expiring"] = "still here"

	image := saveImage(t, source)

	target := newImageStore(t, imageConfig(clock))
	// Something the image does not carry, to prove a load replaces rather than
	// merges. A merge would leave a restarted process holding entries that
	// were deleted before the image was taken.
	if err := target.SetString(ctx, "stale", "from before the load"); err != nil {
		t.Fatal(err)
	}
	if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
		t.Fatalf("loading the image: %v", err)
	}

	if got := contentsOf(t, target); !maps.Equal(got, want) {
		t.Errorf("the loaded store holds %d entries, the image held %d", len(got), len(want))
		for k, v := range want {
			if got[k] != v {
				t.Errorf("key %q came back as %q", k, got[k])
			}
		}
		for k := range got {
			if _, expected := want[k]; !expected {
				t.Errorf("key %q survived a load that did not carry it", k)
			}
		}
	}

	// The expiry travelled with the entry rather than being dropped, which is
	// what stops a warm restart making an expiring entry immortal.
	info, err := target.Expiration(ctx, "expiring")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		t.Errorf("the expiring entry came back as %v, so its expiry did not survive the image", info.State)
	}
	clock.Advance(2 * time.Hour)
	if _, found, err := target.Get(ctx, "expiring"); err != nil || found {
		t.Errorf("the entry outlived its restored expiry: found=%v err=%v", found, err)
	}
}

// The property: an empty store images and loads like any other, and loading its
// image empties the target. A format that could not describe nothing would make
// "save, then load elsewhere" mean something different for the one store where
// the answer matters least and is easiest to get wrong.
func TestAnEmptyStoreImagesAndEmptiesItsTarget(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	image := saveImage(t, newImageStore(t, imageConfig(clock)))

	target := newImageStore(t, imageConfig(clock))
	for i := range 10 {
		if err := target.SetString(ctx, "k"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
		t.Fatalf("loading an empty image: %v", err)
	}
	if got := contentsOf(t, target); len(got) != 0 {
		t.Errorf("loading an empty image left %d entries visible", len(got))
	}
	if entries := target.Stats().Entries; entries != 0 {
		t.Errorf("loading an empty image left %d entries in the table", entries)
	}
	if n, err := target.Len(ctx); err != nil || n != 0 {
		t.Errorf("the emptied store reports %d entries, err=%v", n, err)
	}
}

// The property: a load that fails leaves the store exactly as it was. Half a
// load is a state the store was never in and no caller can reason about, and
// the point of a checksummed format is to refuse before that rather than to
// notice afterwards.
func TestACorruptImageLeavesTheStoreExactlyAsItWas(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))
	for i := range 50 {
		if err := source.SetString(ctx, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	good := saveImage(t, source)

	truncated := bytes.Clone(good)[:len(good)-8]

	flippedPayload := bytes.Clone(good)
	flippedPayload[len(flippedPayload)-1] ^= 0xff

	flippedHeader := bytes.Clone(good)
	// The payload length, which the header's own checksum covers.
	flippedHeader[20] ^= 0x01

	// A header this package would itself write, whose entry count is small
	// enough for the header's own rules and far too large for a payload of
	// this size to hold as an index. It reaches the decoder rather than the
	// header check, which is the part of the format this package owns.
	payload := good[arena.HeaderSize:]
	overclaimed := imageWithHeader(t, payload, uint64(len(payload)/8))

	// One entry against a payload whose last thirty-two bytes are content
	// rather than an index, so the references the decoder reads name bytes
	// that are not there.
	misindexed := imageWithHeader(t, append([]byte{0}, bytes.Repeat([]byte{0xAB}, 39)...), 1)

	cases := map[string][]byte{
		"nothing at all":        nil,
		"not an image":          []byte("this is not an image"),
		"a header and no more":  good[:arena.HeaderSize],
		"a truncated payload":   truncated,
		"a flipped payload bit": flippedPayload,
		"a flipped header bit":  flippedHeader,
		"an overclaimed count":  overclaimed,
		"an index of content":   misindexed,
	}

	for name, image := range cases {
		t.Run(name, func(t *testing.T) {
			target := newImageStore(t, imageConfig(clock))
			if err := target.SetString(ctx, "existing", "original"); err != nil {
				t.Fatal(err)
			}
			if err := target.SetTTL(ctx, "expiring", []byte("original"), time.Hour); err != nil {
				t.Fatal(err)
			}
			before := contentsOf(t, target)

			err := target.LoadImage(ctx, bytes.NewReader(image))
			if err == nil {
				t.Fatal("a corrupt image was accepted")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("a corrupt image reported %v, which is not ErrCorrupt", err)
			}
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("a corrupt image reported %T rather than an *iqkvs.OpError", err)
			}
			if opErr.Operation != iqkvs.OpLoadImage || opErr.Kind != iqkvs.KindCorrupt {
				t.Errorf("a corrupt image reported operation %v kind %v", opErr.Operation, opErr.Kind)
			}

			if after := contentsOf(t, target); !maps.Equal(after, before) {
				t.Errorf("a failed load changed the store from %d entries to %d", len(before), len(after))
			}
			if entries := target.Stats().Entries; entries != 2 {
				t.Errorf("a failed load left %d entries in the table, not the 2 that were there", entries)
			}
		})
	}
}

// The property: a store configured to hold less than the image refuses the
// image whole. Loading as much as fits would leave a store whose contents match
// no image anybody wrote, and the caller would have to compare counts to find
// out.
func TestAnImageBiggerThanTheStoreIsRefusedWhole(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))
	for i := range 5 {
		if err := source.SetString(ctx, "k"+strconv.Itoa(i), "a value of some length"); err != nil {
			t.Fatal(err)
		}
	}
	image := saveImage(t, source)

	bounded := imageConfig(clock)
	bounded.MaxEntries = 3
	target := newImageStore(t, bounded)
	if err := target.SetString(ctx, "own", "v"); err != nil {
		t.Fatal(err)
	}

	err := target.LoadImage(ctx, bytes.NewReader(image))
	if err == nil {
		t.Fatal("an image of five entries was loaded into a store bounded at three")
	}
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("the refusal was %v, which is not ErrCapacity", err)
	}
	if got := contentsOf(t, target); !maps.Equal(got, map[string]string{"own": "v"}) {
		t.Errorf("the refused load changed the store to %v", got)
	}

	// A value the target cannot hold is refused for the same reason and just
	// as completely.
	narrow := imageConfig(clock)
	narrow.MaxValueBytes = 4
	narrowTarget := newImageStore(t, narrow)
	if err := narrowTarget.LoadImage(ctx, bytes.NewReader(image)); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("an image whose values exceed the target's limit reported %v", err)
	}
	if got := contentsOf(t, narrowTarget); len(got) != 0 {
		t.Errorf("the refused load left %d entries behind", len(got))
	}
}

// The property: a subscriber is told its view was replaced, once, and is not
// told a story about puts and deletes that never happened. A subscriber that
// saw the old contents and then the new ones as ordinary edits would have no
// way to know it was looking at a different store.
func TestALoadTellsWatchersTheirViewWasReplaced(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))
	for i := range 5 {
		if err := source.SetString(ctx, "new"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	image := saveImage(t, source)

	target := newImageStore(t, imageConfig(clock))
	for i := range 5 {
		if err := target.SetString(ctx, "old"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}

	var got []iqkvs.Event

	// Subscribing happens here rather than in the goroutine, because the
	// subscription must exist before the load and a goroutine that has not
	// been scheduled has not subscribed.
	events := target.Watch(ctx, iqkvs.WatchOptions{})
	var (
		mu       sync.Mutex
		received []iqkvs.Event
	)
	arrived := make(chan struct{}, 1)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for e, err := range events {
			if err != nil {
				return
			}
			mu.Lock()
			received = append(received, e)
			mu.Unlock()
			select {
			case arrived <- struct{}{}:
			default:
			}
		}
	}()
	take := func() {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, received...)
		received = received[:0]
	}

	if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(2 * time.Second)
	settle := time.NewTimer(100 * time.Millisecond)
	defer settle.Stop()
collect:
	for {
		select {
		case <-arrived:
			take()
			settle.Reset(100 * time.Millisecond)
		case <-ended:
			take()
			break collect
		case <-settle.C:
			take()
			break collect
		case <-deadline:
			t.Fatal("the watcher was told nothing about the load")
		}
	}

	if len(got) != 1 {
		t.Fatalf("a load of five entries over five produced %d events, not one reset", len(got))
	}
	if got[0].Type != iqkvs.EventReset {
		t.Errorf("the event was %v, not a reset", got[0].Type)
	}
}

// The property: a load is one step to a reader that can observe an instant. A
// reader that could see half of it would act on a store that is partly one
// snapshot and partly another, which is a state neither machine ever had.
//
// It is asked of a snapshot rather than of a sequence of separate reads,
// because a sequence of reads spanning a load sees the old contents and then
// the new ones however atomic the load was, and would report a mixture nobody
// ever observed at one instant.
func TestALoadIsOneStepForAReader(t *testing.T) {
	const keys = 512

	target := newImageStore(t, memory.Config{Engine: memory.EngineCOWSingle})
	if target.Descriptor().Atomicity != iqkvs.MultiKey {
		t.Skip("this table publishes a batch a partition at a time, so a reader may see part of a load")
	}

	ctx := testutil.CleanupContext(t)
	images := make([][]byte, 0, 2)
	for _, value := range []string{"alpha", "beta"} {
		source := newImageStore(t, memory.Config{Engine: memory.EngineCOWSingle})
		for i := range keys {
			if err := source.SetString(ctx, "k"+strconv.Itoa(i), value); err != nil {
				t.Fatal(err)
			}
		}
		images = append(images, saveImage(t, source))
	}
	if err := target.LoadImage(ctx, bytes.NewReader(images[0])); err != nil {
		t.Fatal(err)
	}
	switch view := target.Snapshot(); {
	case view != nil:
		view.Release()
	default:
		t.Skip("this table cannot take a snapshot, so it cannot be asked about an instant")
	}

	var (
		mixed atomic.Bool
		views atomic.Int64
		stop  = make(chan struct{})
		done  = make(chan struct{})
	)
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}

			view := target.Snapshot()
			var first string
			uniform := true
			for i := range keys {
				value, found := view.LoadString("k" + strconv.Itoa(i))
				switch {
				case !found:
					uniform = false
				case i == 0:
					first = value
				case value != first:
					uniform = false
				}
			}
			view.Release()

			views.Add(1)
			if !uniform {
				mixed.Store(true)
				return
			}
		}
	}()

	for i := range 40 {
		if err := target.LoadImage(ctx, bytes.NewReader(images[i%2])); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-done

	if mixed.Load() {
		t.Error("one instant held part of one image and part of another")
	}
	if views.Load() == 0 {
		t.Error("the reader never took a snapshot, so this proved nothing")
	}
}

// The property: an entry whose expiry has passed is absent to every operation,
// so it is not in the image; and it is still physically in the table, so a load
// must remove it rather than leave it occupying space nothing can reach. The
// two questions have different answers and this test asks both.
func TestAnImageHoldsWhatAnOperationCanSeeAndALoadRemovesWhatIsThere(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))
	if err := source.SetString(ctx, "lasting", "value"); err != nil {
		t.Fatal(err)
	}
	if err := source.SetTTL(ctx, "fleeting", []byte("value"), time.Minute); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)

	// Measured rather than assumed: the expired entry is still in the table,
	// which is what makes the rest of this test mean anything.
	if entries := source.Stats().Entries; entries != 2 {
		t.Fatalf("the table holds %d entries, so the expired one was reclaimed before the test could use it", entries)
	}
	image := saveImage(t, source)

	target := newImageStore(t, imageConfig(clock))
	if err := target.SetTTL(ctx, "target-fleeting", []byte("value"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := target.SetString(ctx, "target-lasting", "value"); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if entries := target.Stats().Entries; entries != 2 {
		t.Fatalf("the target holds %d entries, so its expired entry was reclaimed too early", entries)
	}

	if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
		t.Fatal(err)
	}

	if got := contentsOf(t, target); !maps.Equal(got, map[string]string{"lasting": "value"}) {
		t.Errorf("the loaded store shows %v, not the one entry the image could see", got)
	}
	// One physically, not two: the expired entry the target held was removed
	// by the load rather than left behind for a sweep that may never come.
	if entries := target.Stats().Entries; entries != 1 {
		t.Errorf("the table holds %d entries after loading an image of one", entries)
	}
}

// The property: every number in an image is big-endian, so an image written on
// one architecture loads on another. This machine has one endianness, so the
// test writes the bytes it expects out by hand rather than by asking the code
// that produced them.
func TestAnImageIsBigEndianOnTheWire(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))
	if err := source.SetString(ctx, "key", "value"); err != nil {
		t.Fatal(err)
	}
	image := saveImage(t, source)

	if got := string(image[:8]); got != "IQKVSAR1" {
		t.Errorf("the image begins %q", got)
	}
	if got := binary.BigEndian.Uint16(image[8:10]); got != 1 {
		t.Errorf("the format version reads %d when read big-endian", got)
	}
	if got := binary.BigEndian.Uint16(image[10:12]); got != 0xFEFF {
		t.Errorf("the byte-order mark reads %#04x when read big-endian", got)
	}

	payload := image[arena.HeaderSize:]
	if got := binary.BigEndian.Uint64(image[16:24]); got != uint64(len(payload)) {
		t.Errorf("the header says %d payload bytes and carries %d", got, len(payload))
	}
	if got := binary.BigEndian.Uint64(image[24:32]); got != 1 {
		t.Errorf("the header says %d entries for a store of one", got)
	}

	// One padding byte, the key, the value, then one thirty-two byte record.
	if len(payload) != 1+3+5+32 {
		t.Fatalf("the payload is %d bytes for a store of one three-byte key and one five-byte value", len(payload))
	}
	if got := string(payload[:9]); got != "\x00keyvalue" {
		t.Errorf("the payload's content is %q", got)
	}

	// The revision is the table's to allocate, so the record is checked field
	// by field rather than against a constant image: the references and the
	// expiry are the format's, the revision is not.
	record := payload[9:]
	if got := binary.BigEndian.Uint64(record[0:8]); got != 1<<24|3 {
		t.Errorf("the key reference reads %#x when read big-endian, not offset 1 length 3", got)
	}
	if got := binary.BigEndian.Uint64(record[8:16]); got != 4<<24|5 {
		t.Errorf("the value reference reads %#x when read big-endian, not offset 4 length 5", got)
	}
	if got := binary.BigEndian.Uint64(record[24:32]); got != 0 {
		t.Errorf("an entry with no expiry recorded %#x", got)
	}
}

// The property: bytes laid out the way the format documents them load, whoever
// wrote them. This is the other half of the cross-machine claim: the image
// above proves this build writes those bytes, and this proves it reads them
// without help from the code that wrote them.
func TestAnImageBuiltByHandLoads(t *testing.T) {
	clock := kvtest.NewClock()

	// Two entries, the second with an expiry, laid out by hand: the padding
	// byte, then the keys and values, then one index record each. The offsets
	// in the records are counted off the content below, which is the arithmetic
	// a writer on another machine would do.
	//
	//	offset 1  length 5   "alpha"
	//	offset 6  length 5   "first"
	//	offset 11 length 4   "beta"
	//	offset 15 length 6   "second"
	const content = "\x00alphafirstbetasecond"
	expiry := clock.Now().Add(time.Hour).UnixNano()

	payload := make([]byte, 0, len(content)+2*32)
	payload = append(payload, content...)
	payload = append(payload, imageRecord(1, 5, 6, 5, 7, 0)...)
	payload = append(payload, imageRecord(11, 4, 15, 6, 9, expiry)...)

	target := newImageStore(t, imageConfig(clock))
	if err := target.LoadImage(testutil.CleanupContext(t), bytes.NewReader(imageWithHeader(t, payload, 2))); err != nil {
		t.Fatalf("a hand-built image was refused: %v", err)
	}

	want := map[string]string{"alpha": "first", "beta": "second"}
	if got := contentsOf(t, target); !maps.Equal(got, want) {
		t.Errorf("the hand-built image loaded as %v", got)
	}
	info, err := target.Expiration(testutil.CleanupContext(t), "beta")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		t.Errorf("the hand-built expiry loaded as %v", info.State)
	}
}

// imageRecord builds one index record the way the format documents it: two
// packed references, a revision and an expiry, all big-endian.
func imageRecord(keyOffset uint64, keyLen int, valueOffset uint64, valueLen int, version uint64, expiry int64) []byte {
	record := make([]byte, 32)
	binary.BigEndian.PutUint64(record[0:8], keyOffset<<24|uint64(keyLen))
	binary.BigEndian.PutUint64(record[8:16], valueOffset<<24|uint64(valueLen))
	binary.BigEndian.PutUint64(record[16:24], version)
	binary.BigEndian.PutUint64(record[24:32], uint64(expiry))
	return record
}

// imageWithHeader wraps a payload in a header the arena package would itself
// write, so that a test can hand the store a well-formed file whose contents
// are whatever it wants to try.
func imageWithHeader(tb testing.TB, payload []byte, entries uint64) []byte {
	tb.Helper()
	head, err := arena.Header{
		PayloadLen: uint64(len(payload)),
		Entries:    entries,
		PayloadCRC: crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)),
	}.MarshalBinary()
	if err != nil {
		tb.Fatalf("building an image header: %v", err)
	}
	return append(head, payload...)
}

// Arbitrary bytes must never panic and must never change the store. A loader is
// the one place a stored file becomes program state, so it is the one place
// where a length nobody checked turns a damaged disk into a crash or worse.
func FuzzLoadImage(f *testing.F) {
	clock := kvtest.NewClock()
	source := memory.NewReadMostly(imageConfig(clock))
	if err := source.SetString(f.Context(), "seed", "value"); err != nil {
		f.Fatal(err)
	}
	if err := source.SetTTL(f.Context(), "seed-ttl", []byte("value"), time.Hour); err != nil {
		f.Fatal(err)
	}
	var buf bytes.Buffer
	if err := source.SaveImage(f.Context(), &buf); err != nil {
		f.Fatal(err)
	}
	_ = source.Close()
	good := buf.Bytes()

	f.Add([]byte(nil))
	f.Add([]byte("IQKVSAR1"))
	f.Add(good)
	f.Add(good[:len(good)-1])
	f.Add(append(bytes.Clone(good), 0, 0, 0))
	flipped := bytes.Clone(good)
	flipped[len(flipped)-3] ^= 0x80
	f.Add(flipped)

	f.Fuzz(func(t *testing.T, data []byte) {
		st := memory.NewReadMostly(memory.Config{
			// No sweeper behind the test, so what the store holds after a load
			// is what the load put there.
			Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
		})
		defer func() { _ = st.Close() }()

		ctx := testutil.CleanupContext(t)
		for i := range 4 {
			if err := st.SetString(ctx, "kept"+strconv.Itoa(i), "value"); err != nil {
				t.Fatal(err)
			}
		}
		before := contentsOf(t, st)

		// The same bytes through the file path, which on most platforms reads
		// them through a memory map and validates them in place. The two paths
		// must agree about every input: what one refuses the other refuses,
		// and what one loads the other loads identically.
		path := filepath.Join(t.TempDir(), "image")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		mapped := memory.NewReadMostly(memory.Config{Expiration: memory.ExpirationConfig{SweepInterval: time.Hour}})
		defer func() { _ = mapped.Close() }()
		for i := range 4 {
			if err := mapped.SetString(ctx, "kept"+strconv.Itoa(i), "value"); err != nil {
				t.Fatal(err)
			}
		}
		_, fileErr := mapped.LoadImageFile(ctx, path)

		if err := st.LoadImage(ctx, bytes.NewReader(data)); err != nil {
			if after := contentsOf(t, st); !maps.Equal(after, before) {
				t.Fatalf("a refused image changed the store from %d entries to %d", len(before), len(after))
			}
			if fileErr == nil {
				t.Fatalf("the reader refused an image the file path loaded: %v", err)
			}
			if after := contentsOf(t, mapped); !maps.Equal(after, before) {
				t.Fatalf("a refused image file changed the store from %d entries to %d", len(before), len(after))
			}
			return
		}
		if fileErr != nil {
			t.Fatalf("the file path refused an image the reader loaded: %v", fileErr)
		}
		if a, b := contentsOf(t, st), contentsOf(t, mapped); !maps.Equal(a, b) {
			t.Fatalf("the reader loaded %d entries and the file path %d, or different ones", len(a), len(b))
		}
		// A load that succeeded is allowed to have changed everything. What it
		// is not allowed to do is leave the store unusable afterwards.
		if _, err := st.Len(ctx); err != nil {
			t.Fatalf("the store was unusable after a load: %v", err)
		}
	})
}

// The same, past the checksum. Random bytes almost never carry a valid CRC, so
// without this the decoder itself, which is the part this package owns, would
// be reached by the fuzzer roughly never.
func FuzzLoadImagePayload(f *testing.F) {
	f.Add([]byte{0}, uint32(0))
	f.Add([]byte("\x00alphafirst"), uint32(1))
	f.Add(append([]byte{0}, imageRecord(1, 0, 1, 0, 1, 0)...), uint32(1))
	f.Add(append([]byte("\x00alphafirst"), imageRecord(1, 5, 6, 5, 1, 0)...), uint32(1))

	f.Fuzz(func(t *testing.T, payload []byte, entries uint32) {
		if len(payload) == 0 {
			// An arena always holds at least its padding byte, and an image
			// that claims none is refused by the header before the decoder
			// sees it, which FuzzLoadImage already covers.
			payload = []byte{0}
		}
		// The header refuses a count larger than the payload could hold
		// whatever this test does, so the interesting counts are the ones a
		// header can carry.
		claimed := uint64(entries) % (uint64(len(payload)) + 1)

		st := memory.NewReadMostly(memory.Config{
			Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
		})
		defer func() { _ = st.Close() }()

		ctx := testutil.CleanupContext(t)
		if err := st.SetString(ctx, "kept", "value"); err != nil {
			t.Fatal(err)
		}
		before := contentsOf(t, st)

		image := imageWithHeader(t, payload, claimed)
		if err := st.LoadImage(ctx, bytes.NewReader(image)); err != nil {
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a well-formed header over arbitrary content reported %v, which is not ErrCorrupt", err)
			}
			if after := contentsOf(t, st); !maps.Equal(after, before) {
				t.Fatalf("a refused image changed the store from %d entries to %d", len(before), len(after))
			}
			return
		}
		if entries := st.Stats().Entries; entries != int64(claimed) {
			t.Fatalf("an image of %d entries loaded as %d", claimed, entries)
		}
	})
}

// The property: a load a cache refuses costs the cache nothing. What it held is
// what it still holds, and not one entry was evicted on the way to the refusal.
// A load either fits without evicting or is refused without evicting; there is
// no third answer.
//
// The first defect this was written for: the refusal consulted only
// Config.MaxEntries, which the bounded front end deliberately leaves at zero
// because the table keeps the bound itself. The check was therefore dead on the
// only engine that has a capacity. The image reached the swap, the table evicted
// the caller's entries to make room for an image that could never fit, the batch
// then failed for capacity anyway, and the caller was handed ErrCapacity by a
// store that had just been emptied on its way to producing it.
//
// The second defect, which is why this test no longer looks the way it did: the
// refusal was then made to consult the table's bound, but as a single number. An
// evicting table does not keep its bound as a single number. It divides the
// bound across its shards and refuses per shard, in the reservation that runs
// before a batch is applied and after that reservation has evicted. An image
// well inside the published bound therefore still reached the swap whenever the
// hashing put more of it into one shard than that shard's share, and the swap
// evicted and then failed exactly as before. Observed with that defect in place
// on this configuration: images well inside the published bound returned
// ErrCapacity having taken entries out of the cache and evicted on the way.
//
// The first version of this test set Shards to 1. One shard is the only shard
// count at which the whole store's bound and every shard's bound are the same
// number, which is to say the only configuration in which the second defect
// cannot happen. It pinned the one place the property held. The default shard
// count is used here for that reason, and nothing else about the configuration
// is pinned either.
//
// Hashing is seeded per store instance, so which sizes a given run refuses is
// not fixed, and this test does not pretend it is. It asserts the implication
// for every size, and then insists that at least one size was refused, so that a
// run which happened to refuse nothing fails rather than passing on having
// exercised nothing.
func TestALoadTooLargeForACacheLeavesTheCacheAsItWas(t *testing.T) {
	const (
		bound = 1000
		own   = 904
	)
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	// From a tenth of the bound up to the whole of it. The small sizes are here
	// so that a run in which the refusal has become too eager fails too: a cache
	// bounded at a thousand that cannot load a hundred entries is as wrong as one
	// that evicts on its way to a refusal.
	sizes := []int{100, 200, 400, 600, 800, 900, 950, 1000}

	images := make(map[int][]byte, len(sizes))
	for _, n := range sizes {
		source := newImageStore(t, imageConfig(clock))
		for i := range n {
			if err := source.SetString(ctx, "img"+strconv.Itoa(i), "v"); err != nil {
				t.Fatal(err)
			}
		}
		images[n] = saveImage(t, source)
	}

	refused := 0
	for _, n := range sizes {
		cfg := imageConfig(clock)
		cfg.MaxEntries = bound
		target := memory.NewReadMostlyCache(cfg)

		// The bound is the table's here and not the front end's, which is the
		// whole point: it is read from the descriptor rather than from the
		// configuration, because the configuration is not where a cache's bound
		// lives.
		if got := target.Descriptor().Limits.MaxEntries; got != bound {
			t.Fatalf("the cache publishes a bound of %d, so this test is not asking what it means to", got)
		}
		for i := range own {
			if err := target.SetString(ctx, "own"+strconv.Itoa(i), "kept"); err != nil {
				t.Fatal(err)
			}
		}

		// The cache has already discarded some of these, because 904 keys over
		// the default sixty-four shards do not divide evenly into those shards'
		// shares of a thousand and a shard over its share evicts. That is the
		// cache doing its job, and it is why what follows is compared against
		// what the cache held at the instant of the load rather than against 904.
		before := contentsOf(t, target)
		evictedBefore := target.Stats().Evicted

		err := target.LoadImage(ctx, bytes.NewReader(images[n]))
		after := contentsOf(t, target)
		evicted := target.Stats().Evicted - evictedBefore

		// Asserted whichever way the load went, because it is the whole property:
		// a load is not a thing that discards entries. If it fits it is applied,
		// and if it does not it is refused, and neither of those evicts.
		if evicted != 0 {
			t.Errorf("a %d entry image into a cache holding %d evicted %d entries, and a load must never evict",
				n, len(before), evicted)
		}

		switch {
		case err != nil:
			refused++
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("a %d entry image was refused with %v, which is not ErrCapacity", n, err)
			}
			if !maps.Equal(after, before) {
				t.Errorf("a refused %d entry image left the cache holding %d entries rather than the %d it held",
					n, len(after), len(before))
			}
			if entries := target.Stats().Entries; entries != int64(len(before)) {
				t.Errorf("a refused %d entry image left %d entries in the table, not the %d that were there",
					n, entries, len(before))
			}
		default:
			if len(after) != n {
				t.Errorf("a %d entry image loaded cleanly but left the cache holding %d entries", n, len(after))
			}
		}
		_ = target.Close()
	}

	if refused == 0 {
		t.Fatalf("no image from %v was refused by a cache bounded at %d, so this run never reached the refusal it exists to test",
			sizes, bound)
	}
}

// The property: a load moves the entry count by what the swap actually did, so
// the count still describes the store once the load is over. That count is the
// admission gate's, and a gate reading a count the store does not have is a
// bound the store does not keep.
//
// The defect this was written for: the count was stored absolutely, as the
// number of entries the image carried. A key created between the load's
// enumeration and that store survives the load, which this method's own
// documentation promises, and its increment was overwritten. Measured with the
// defect in place: an image of four thousand loaded while four goroutines wrote
// left the store holding four thousand seven hundred and fifty entries and the
// gate counting four thousand and four of them.
//
// The count is not exported, so it is measured through the gate: with the
// writers stopped, every further creation is accepted until the count reaches
// the bound, so what the store holds plus what it still accepts is the bound
// exactly, and only if the count agrees with the contents. The bound is far
// above anything the load reaches because the gate is check-then-act and a
// writer that passed it while the load had not yet published its count is a
// writer that overshoots a near bound; that overshoot is a separate property
// and asking for it here would make this test about something else. The striped
// engine is the one asked, because filling to a bound that high on a
// copy-on-write table would copy the table once per key.
//
// The window is real but narrow, so the test loops until it has landed a key in
// it and says so rather than passing on a race it never won.
func TestALoadCountsWhatItChangedRatherThanWhatItCarried(t *testing.T) {
	const (
		bound  = 200000
		loaded = 4000
	)

	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)
	cfg := imageConfig(clock)
	cfg.Engine = memory.EngineStriped

	source := memory.NewBalanced(cfg)
	t.Cleanup(func() { _ = source.Close() })
	for i := range loaded {
		if err := source.SetString(ctx, "img"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	image := saveImage(t, source)

	bounded := cfg
	bounded.MaxEntries = bound
	for attempt := range 8 {
		target := memory.NewBalanced(bounded)

		var (
			writers sync.WaitGroup
			stop    atomic.Bool
		)
		for w := range 4 {
			writers.Add(1)
			go func(w int) {
				defer writers.Done()
				for i := 0; !stop.Load(); i++ {
					if err := target.SetString(ctx, "live-"+strconv.Itoa(w)+"-"+strconv.Itoa(i), "v"); err != nil {
						t.Error(err)
						return
					}
				}
			}(w)
		}
		if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
			t.Fatal(err)
		}
		stop.Store(true)
		writers.Wait()

		held, err := target.Len(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if held == loaded {
			// Nothing was written inside the window, so there was nothing for
			// a stored count to overwrite and this attempt proves nothing.
			_ = target.Close()
			continue
		}

		accepted := 0
		for i := range bound {
			if err := target.SetString(ctx, "fill"+strconv.Itoa(i), "v"); err != nil {
				if !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("filling the store reported %v", err)
				}
				break
			}
			accepted++
		}
		if int64(accepted)+held != bound {
			t.Errorf("attempt %d: the store held %d entries after the load and accepted %d more before"+
				" refusing, which is %d against a bound of %d, so the gate is counting a store that is"+
				" not the one it is guarding", attempt, held, accepted, int64(accepted)+held, bound)
		}
		_ = target.Close()
		return
	}
	t.Skip("no key was created inside the load's window in eight attempts, so this proved nothing")
}

// The property: the image format's own limit on a key and on a value is stated,
// is enforced where the format is built, and is enforced at exactly the byte
// the reference can no longer name.
//
// The defect this was written for: a store accepted a value of any size, because
// nothing on the write path knew about images, and an index record names a
// value with a twenty-four bit length. Sixteen megabytes was therefore a value
// a store took and could never save, and the only report of it was the arena's,
// which names a length and a limit and not the key they belong to.
//
// The refusal has since moved forward to the write, which is where a caller can
// still do something about it, so what these cases check is that an item no
// reference can name cannot be got into a store at all. SaveImage keeps its own
// check as a backstop, and nothing public can reach it any more, so
// TestTheImageBuilderRefusesAnItemNoReferenceCanName exercises it directly.
func TestAnImageRefusesTheKeysAndValuesItsReferencesCannotName(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	// Counted from the reference's shape rather than restated: an offset and a
	// length share sixty-four bits, and the length has twenty-four of them.
	if want := 1<<24 - 1; memory.MaxImageItemBytes != want {
		t.Fatalf("MaxImageItemBytes is %d, and a twenty-four bit length holds %d",
			memory.MaxImageItemBytes, want)
	}

	t.Run("the largest item there is round trips", func(t *testing.T) {
		source := newImageStore(t, imageConfig(clock))
		value := strings.Repeat("v", memory.MaxImageItemBytes)
		if err := source.SetString(ctx, "big", value); err != nil {
			t.Fatal(err)
		}
		image := saveImage(t, source)

		target := newImageStore(t, imageConfig(clock))
		if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
			t.Fatalf("an image holding the largest value it can name was refused: %v", err)
		}
		got, found, err := target.GetString(ctx, "big")
		if err != nil || !found {
			t.Fatalf("the largest value there is did not survive the round trip: found=%v err=%v", found, err)
		}
		if len(got) != len(value) {
			t.Errorf("the value came back as %d bytes rather than %d", len(got), len(value))
		}
	})

	cases := map[string]struct {
		key, value string
		sentinel   error
	}{
		"one byte of value too many": {
			key:      "the-key",
			value:    strings.Repeat("v", memory.MaxImageItemBytes+1),
			sentinel: iqkvs.ErrValueTooLarge,
		},
		"one byte of key too many": {
			key:      strings.Repeat("k", memory.MaxImageItemBytes+1),
			value:    "v",
			sentinel: iqkvs.ErrKeyTooLarge,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			source := newImageStore(t, imageConfig(clock))

			err := source.SetString(ctx, tc.key, tc.value)
			if err == nil {
				t.Fatal("the store took an item no image reference can name, so it is holding" +
					" something it cannot save")
			}
			if !errors.Is(err, tc.sentinel) {
				t.Errorf("the refusal was %v, which is not %v", err, tc.sentinel)
			}
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("the refusal was %T rather than an *iqkvs.OpError", err)
			}
			if opErr.Operation != iqkvs.OpSet || opErr.Kind != iqkvs.KindInvalid {
				t.Errorf("the refusal reported operation %v kind %v", opErr.Operation, opErr.Kind)
			}

			// The store is empty, so it can still save an image of itself. A
			// refusal that had stored the item first would leave the same store
			// unimageable as before, with the error looking like a success.
			if err := source.SaveImage(ctx, io.Discard); err != nil {
				t.Errorf("SaveImage: %v; the refused write left something behind", err)
			}
		})
	}
}

// The property: two loads running at once leave the store holding one of the
// two images, whole. Not both of them, and not a mixture.
//
// The defect this was written for: a load enumerates the keys it is going to
// remove and then removes them, and it removes only what it enumerated. Two
// loads interleaving therefore each left behind the keys the other had written
// between those two steps, and the store finished holding the union of both
// images. The first round documented that on LoadImage as something the caller
// should serialise, which is a defect written down rather than a defect fixed.
// With the fix reverted this test catches the union within a few rounds, and with
// it in place four hundred rounds find nothing. How many rounds the defect needs
// depends on the machine and its load, which is why the count below is set high
// enough not to depend on that rather than chosen to reproduce a rate.
//
// The images are disjoint and tiny so that a union is unmistakable rather than
// something to be counted: three keys is one image, and anything else is the
// store still holding part of the other. Four hundred rounds because the window
// is a few instructions wide and a single round almost never lands in it.
func TestTwoLoadsAtOnceLeaveTheStoreHoldingOneWholeImage(t *testing.T) {
	const rounds = 400

	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()

	image := func(prefix string) []byte {
		source := newImageStore(t, imageConfig(clock))
		for i := range 3 {
			if err := source.SetString(ctx, prefix+strconv.Itoa(i), "v"); err != nil {
				t.Fatal(err)
			}
		}
		return saveImage(t, source)
	}
	first, second := image("a"), image("b")

	wantFirst := map[string]string{"a0": "v", "a1": "v", "a2": "v"}
	wantSecond := map[string]string{"b0": "v", "b1": "v", "b2": "v"}

	for round := range rounds {
		target := memory.NewReadMostly(imageConfig(clock))

		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(1)
		go func() { defer wg.Done(); errs[0] = target.LoadImage(ctx, bytes.NewReader(first)) }()
		wg.Add(1)
		go func() { defer wg.Done(); errs[1] = target.LoadImage(ctx, bytes.NewReader(second)) }()
		wg.Wait()

		for _, err := range errs {
			if err != nil {
				t.Fatalf("round %d: a load failed: %v", round, err)
			}
		}
		if got := contentsOf(t, target); !maps.Equal(got, wantFirst) && !maps.Equal(got, wantSecond) {
			t.Fatalf("round %d: two loads at once left the store holding %v, which is neither image", round, got)
		}
		_ = target.Close()
	}
}

// The property: a load reclaims the count of an entry whose expiry has passed
// and which no sweep has reached. Such an entry is physically in the table and
// invisible to every operation, and reclaiming exactly that space is part of
// what a load is for, so both the slot and the store's count of it have to go.
//
// The defect this was written for: replaceWithImage runs its batch at the zero
// time, which makes every expiry comparison false so that the batch acts on what
// is physically in the table rather than on what an operation can see. Handing
// it the real time instead makes the table report an expired entry as absent;
// the removal is then counted as having removed nothing, the slot goes and the
// count of it does not, and the store is left believing it holds entries it does
// not have. Nothing anywhere covered that argument: changed to s.nowIfNeeded(),
// the whole repository still passed under race, which is how this test came to
// be written.
//
// The count is not exported, so it is measured through the admission gate, which
// is the thing that reads it. With the store bounded, what it holds plus what it
// will still accept is the bound exactly, and only if the count agrees with the
// contents. Measured with the real time in place, on a store bounded at a
// hundred holding ten expired entries and five live ones and then loaded with a
// three-key image: it held three and accepted eighty-seven more, which is ninety
// against a bound of a hundred. The ten expired entries had left the table and
// not the count.
//
// Every engine kind is asked, because the argument is the store's and not any
// one table's, and the first round's measurement found it on fifteen of the
// seventeen.
func TestALoadReclaimsTheCountOfAnExpiredEntryItRemoved(t *testing.T) {
	const (
		bound   = 100
		expired = 10
		live    = 5
		carried = 3
	)

	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineBounded {
			// It keeps its own bound, so the store zeroes Config.MaxEntries and
			// stands its own gate down. The gate this measures through is not
			// the one in force there, and what a load does to that table's
			// accounting is TestALoadTooLargeForACacheLeavesTheCacheAsItWas.
			continue
		}

		t.Run(kind.String(), func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := kvtest.NewClock()

			cfg := imageConfig(clock)
			cfg.Engine = kind
			cfg.MaxEntries = bound

			// The gate is the measuring instrument, so it is checked before it
			// is used. An engine whose gate does not hold with no expiry and no
			// load anywhere near it cannot say anything about what a load does
			// to the count, and a failure here would be that engine's defect
			// reported as this one.
			probe := memory.NewBalanced(cfg)
			accepted := 0
			for i := range bound * 3 {
				if err := probe.SetString(ctx, "probe"+strconv.Itoa(i), "v"); err != nil {
					break
				}
				accepted++
			}
			_ = probe.Close()
			if accepted != bound {
				t.Skipf("this engine accepts %d distinct keys against a bound of %d with no expiry and no load involved, so its admission gate cannot measure what a load does to the count",
					accepted, bound)
			}

			source := memory.NewBalanced(imageConfig(clock))
			for i := range carried {
				if err := source.SetString(ctx, "img"+strconv.Itoa(i), "v"); err != nil {
					t.Fatal(err)
				}
			}
			img := saveImage(t, source)
			_ = source.Close()

			st := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = st.Close() })
			for i := range expired {
				if err := st.SetTTL(ctx, "exp"+strconv.Itoa(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			for i := range live {
				if err := st.SetString(ctx, "keep"+strconv.Itoa(i), "v"); err != nil {
					t.Fatal(err)
				}
			}
			// Past the expiry, with the sweep interval an hour, so the ten are
			// invisible to every operation and still physically in the table.
			// That is the state a load has to account for correctly, and a swept
			// store would not have it.
			clock.Advance(2 * time.Minute)

			if err := st.LoadImage(ctx, bytes.NewReader(img)); err != nil {
				t.Fatalf("loading a %d entry image: %v", carried, err)
			}

			held, err := st.Len(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if held != carried {
				t.Fatalf("the load left %d entries, not the %d the image carried", held, carried)
			}

			room := 0
			for i := range bound * 3 {
				if err := st.SetString(ctx, "after"+strconv.Itoa(i), "v"); err != nil {
					break
				}
				room++
			}
			if total := held + int64(room); total != bound {
				t.Errorf("the store holds %d entries and accepted %d more, which is %d against a bound of %d: the load took the %d expired entries out of the table and not out of the count",
					held, room, total, bound, expired)
			}
		})
	}
}

// The property: Stats reports each refusal once. Rejected is one number with two
// contributors, this front end and a table that keeps its own bound, and a
// caller reading it is asking how many writes the store turned away for want of
// capacity.
//
// The defect this was written for: the front end set the field from its own
// counter, called into the table, and then added the field back to itself to
// make up for the one table that assigned the field rather than adding to it.
// Sixteen of the seventeen engines leave the field alone, so on those the front
// end's own count survived the call and was then added to itself. Measured: a
// store bounded at two, given four distinct keys and refusing two of them,
// reported four; three refusals were reported as six. The fix is that the one
// table which contributes adds, which is TestStatsAddsItsRejectionsToTheOnesItWasGiven
// in the bounded package, and that nothing is done to the field here.
//
// The assertion this package already had is that Rejected is not zero, which a
// doubled count satisfies and which is why nothing caught this. This one counts.
func TestRejectedCountsEveryRefusalExactlyOnce(t *testing.T) {
	const (
		bound   = 2
		offered = 4
	)
	ctx := testutil.CleanupContext(t)

	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineBounded {
			// It evicts rather than refusing, so a bound of two would report no
			// refusals at all. Its own contribution is asked for below, where a
			// policy that refuses is named.
			continue
		}
		t.Run(kind.String(), func(t *testing.T) {
			cfg := memory.Config{Engine: kind, MaxEntries: bound}
			st := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = st.Close() })

			turnedAway := uint64(0)
			for i := range offered {
				if err := st.SetString(ctx, "k"+strconv.Itoa(i), "v"); err != nil {
					if !errors.Is(err, iqkvs.ErrCapacity) {
						t.Fatalf("a write failed with %v, which is not ErrCapacity", err)
					}
					turnedAway++
				}
			}
			if turnedAway == 0 {
				// A refusal is what this counts, so an engine that refuses
				// nothing has nothing for it to count and the arithmetic it
				// checks never runs. That is a defect in that engine and not in
				// this accounting, so it is said out loud rather than reported
				// here as a wrong Rejected: newStore stands the front end's
				// admission gate down whenever the table publishes a non-zero
				// Traits().MaxEntries, and the rmk table publishes a structural
				// slot cap there rather than a bound it enforces on the caller's
				// behalf, so Config.MaxEntries is dropped and nothing keeps it.
				t.Skipf("%d distinct keys into a store asked to hold %d were all accepted, so this engine has no refusal for Rejected to count",
					offered, bound)
			}
			if got := st.Stats().Rejected; got != turnedAway {
				t.Errorf("the store turned %d writes away and reports Rejected %d", turnedAway, got)
			}
		})
	}

	// The evicting table's own contribution, which is the half that has to keep
	// arriving now that the front end no longer adds the field to itself. The
	// bound is well above the shard count so that the shards have shares to
	// refuse from, and the count of refusals is taken from the errors rather
	// than predicted, because which key lands in which shard is seeded per store.
	t.Run("bounded", func(t *testing.T) {
		cfg := memory.Config{MaxEntries: 256, Eviction: "reject"}
		st := memory.NewBalancedCache(cfg)
		t.Cleanup(func() { _ = st.Close() })

		turnedAway := uint64(0)
		for i := range 400 {
			if err := st.SetString(ctx, "k"+strconv.Itoa(i), "v"); err != nil {
				if !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("a write failed with %v, which is not ErrCapacity", err)
				}
				turnedAway++
			}
		}
		if turnedAway == 0 {
			t.Fatal("400 distinct keys into a reject-mode cache bounded at 256 were all accepted")
		}
		if got := st.Stats().Rejected; got != turnedAway {
			t.Errorf("the cache turned %d writes away and reports Rejected %d", turnedAway, got)
		}
	})
}

// epochClock is a clock set before the Unix epoch, so that every deadline a
// store using it writes is a negative integer.
//
// It is a configuration a caller reaches in one line, [Config.Clock] with an
// instant in the past, and it is the only way to get a negative deadline into a
// store: a written one is a clock reading plus a duration that is never
// negative.
func epochClock() *kvtest.Clock {
	return kvtest.NewClockAt(time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC))
}

// The property: loading one image into one store repeatedly leaves the store's
// occupancy count where its contents are. A load that reuses a slot has taken
// no new place, whatever the deadline in that slot happens to be, so the count
// [Config.MaxEntries] is kept against does not move for it.
//
// The defect this was written for: the load moved that count from
// [engine.Result.PrevFound], which is what an operation can see, where every
// other occupancy site in the store moves it from PrevPresent, which is what is
// physically there. The comment defended the difference by saying the batch runs
// at a time nothing can be expired at, and that is true only while no deadline
// is negative. A clock set before the epoch makes every deadline negative, the
// zero time reports every one of them as long past, and each load then counted a
// slot it had reused as a slot it had taken. The drift is permanent: nothing
// afterwards recounts.
//
// Measured before the fix, on the balanced front end over the default table: a
// store bounded at eight, loaded three times with a one key image saved by a
// store whose clock read 1900, held one entry and accepted five more where it
// had room for seven. Neither Len nor Stats().Entries moves, because the table
// really does hold one entry; the count that drifted is the store's own and the
// only thing a caller can see it through is what the store will still take.
//
// Not the default configuration, and every departure is the state under
// examination. The bound is what makes the count observable at all. The clock is
// what makes a deadline negative. The sweep interval is an hour so that no
// background pass can reclaim the entry this is counting; see [imageConfig].
func TestRepeatedLoadsOfOneImageDoNotDriftTheBound(t *testing.T) {
	const (
		bound = 8
		loads = 3
	)

	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineBounded {
			// It keeps its own bound, so the store zeroes Config.MaxEntries and
			// stands the gate this measures through down; see
			// TestALoadReclaimsTheCountOfAnExpiredEntryItRemoved, which skips it
			// for the same reason.
			continue
		}

		t.Run(kind.String(), func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := epochClock()

			cfg := imageConfig(clock)
			cfg.Engine = kind
			cfg.MaxEntries = bound

			source := memory.NewBalanced(imageConfig(clock))
			if err := source.SetTTL(ctx, "carried", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			img := saveImage(t, source)
			_ = source.Close()

			st := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = st.Close() })
			for i := range loads {
				if err := st.LoadImage(ctx, bytes.NewReader(img)); err != nil {
					t.Fatalf("load %d: %v", i+1, err)
				}
				held, err := st.Len(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if held != 1 {
					t.Fatalf("after load %d the store holds %d entries, not the one the image carries", i+1, held)
				}
			}

			held, err := st.Len(ctx)
			if err != nil {
				t.Fatal(err)
			}
			room := 0
			for i := range bound * 3 {
				if err := st.SetString(ctx, "after"+strconv.Itoa(i), "v"); err != nil {
					break
				}
				room++
			}
			if total := held + int64(room); total != bound {
				t.Errorf("the store holds %d entries and accepted %d more, which is %d against a bound of %d: %d loads of a one entry image each counted the slot they reused as a place they took",
					held, room, total, bound, loads)
			}
		})
	}
}

// The property: a load replaces the store's contents. A key the image does not
// carry is gone afterwards, whatever deadline it was holding.
//
// The defect this was written for: the entries a load removes were enumerated at
// the zero time, on the argument that no expiry comparison can be true there. A
// negative deadline is at or before the zero time, so an entry carrying one was
// reported as already expired, was never queued for removal, and survived the
// load. The store's own clock says that entry is live, so it was still visible
// afterwards: a load that promises to replace the contents left a key behind
// that the image had never heard of.
//
// Measured before the fix, on the balanced front end over the default table: a
// store whose clock read 1900, holding one hour-long key, loaded with a one key
// image that did not name it, held both keys afterwards and answered a Get for
// the one the image had replaced.
//
// The clock is the state under examination, for the reason [epochClock] gives.
// Every engine kind is asked because the enumeration is the store's and what it
// walks is the table's.
func TestALoadRemovesAKeyWhoseDeadlineIsBeforeTheEpoch(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			clock := epochClock()

			cfg := imageConfig(clock)
			cfg.Engine = kind
			if cfg.Validate(memory.EngineStriped) != nil {
				// The kind discards entries rather than refusing, so it has to
				// be told what to discard and how much room it has. Which kind
				// that is comes from Validate rather than from a name written
				// here, so a second evicting candidate is covered on the day it
				// is registered, and the bound is far above the two entries
				// here so that nothing is discarded for want of room.
				cfg.Eviction = memory.EvictionPolicies()[0]
				cfg.MaxEntries = 1024
			}

			source := memory.NewBalanced(imageConfig(clock))
			if err := source.SetString(ctx, "carried", "v"); err != nil {
				t.Fatal(err)
			}
			img := saveImage(t, source)
			_ = source.Close()

			st := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = st.Close() })
			// Live on this store's clock, and negative as an integer, which is
			// the entry the enumeration used to skip.
			if err := st.SetTTL(ctx, "replaced", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			switch _, ok, err := st.GetString(ctx, "replaced"); {
			case err != nil:
				t.Fatal(err)
			default:
				if !ok {
					t.Fatal("the entry this test is about is not visible before the load, so the load is not what removes it")
				}
			}

			if err := st.LoadImage(ctx, bytes.NewReader(img)); err != nil {
				t.Fatal(err)
			}

			switch _, ok, err := st.GetString(ctx, "replaced"); {
			case err != nil:
				t.Fatal(err)
			default:
				if ok {
					t.Error("a key the image did not carry is still visible after the load")
				}
			}
			if got := contentsOf(t, st); !maps.Equal(got, map[string]string{"carried": "v"}) {
				t.Errorf("the load left the store holding %v, which is not the image", got)
			}
		})
	}
}

// The property: the count a load moves follows the slots it took and gave back,
// and not what an operation could see in them, whatever instant the load's own
// batch runs at.
//
// The defect this was written for is the one
// [TestRepeatedLoadsOfOneImageDoNotDriftTheBound] describes, and this is the
// arm that separates the two halves of its fix. Correcting the instant the load
// acts at closes the drift on its own, because at an instant nothing can be
// expired at the two views agree; correcting the accounting closes it on its
// own for the same reason from the other side. The one deadline where the
// instant cannot help is the smallest instant there is, because that is the
// only value [engine.Record.Expired] still answers true for; see [physicalNow].
// An entry carrying it is invisible to every operation for ever, and a load
// that counts from the visible view counts its slot again on every load that
// reuses it.
//
// The image is built by hand because that deadline is not one a write can
// produce: a written deadline is a clock reading plus a duration that is never
// negative. It is one a file can name, the loader takes any of the sixty-four
// bits it is given, and LoadImage is a public entry point, so this is a
// caller's reach and not an internal one.
//
// Measured with the count taken from the visible view: the store took seven
// keys after two loads where it had room for eight.
//
// The bound is what makes the count observable, for the reason
// [TestALoadReclaimsTheCountOfAnExpiredEntryItRemoved] gives, and the sweep
// interval of an hour is [imageConfig]'s, so that what a load leaves behind is
// still there to be counted.
func TestALoadCountsTheSlotOfAnEntryNoInstantCanSee(t *testing.T) {
	const (
		bound = 8
		loads = 2
	)
	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()

	// One entry, laid out the way TestAnImageBuiltByHandLoads lays one out,
	// carrying the smallest instant an expiry can be.
	//
	//	offset 1 length 5 "alpha"
	//	offset 6 length 5 "first"
	const content = "\x00alphafirst"
	payload := append([]byte(content), imageRecord(1, 5, 6, 5, 1, math.MinInt64)...)
	img := imageWithHeader(t, payload, 1)

	cfg := imageConfig(clock)
	cfg.MaxEntries = bound
	st := memory.NewBalanced(cfg)
	t.Cleanup(func() { _ = st.Close() })

	for i := range loads {
		if err := st.LoadImage(ctx, bytes.NewReader(img)); err != nil {
			t.Fatalf("load %d: %v", i+1, err)
		}
		switch held, err := st.Len(ctx); {
		case err != nil:
			t.Fatal(err)
		default:
			if held != 0 {
				t.Fatalf("after load %d the store shows %d visible entries, and an entry expired at every instant is visible at none", i+1, held)
			}
		}
	}

	// The one slot the image left behind is holding space and nothing can see
	// it, so the store has room for the bound: seven fresh keys, and an eighth
	// once the escape from the bound has given that slot back. What a load that
	// counted the slot twice leaves is room for one fewer.
	room := 0
	for i := range bound * 3 {
		if err := st.SetString(ctx, "after"+strconv.Itoa(i), "v"); err != nil {
			break
		}
		room++
	}
	if room != bound {
		t.Errorf("the store took %d keys against a bound of %d after %d loads of a one entry image: the load counted the slot it reused as a place it took",
			room, bound, loads)
	}
}
