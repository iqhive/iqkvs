package memory_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/internal/sequtil"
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
	Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error]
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

	advance, finish := sequtil.Pull2(st.Scan(testutil.CleanupContext(tb), iqkvs.ScanOptions{Values: true, Unbounded: true}))
	defer finish()
	for {
		e, err, available := advance()
		if !available {
			break
		}

		if err != nil {
			tb.Fatalf("scanning the store: %v", err)
		}
		out[e.Key] = string(e.Value)

	}
	finish()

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
			opErr, ok := errutil.AsType[*iqkvs.OpError](err)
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

	// Subscribing happens here rather than in the goroutine, because the
	// subscription must exist before the load and a goroutine that has not
	// been scheduled has not subscribed.
	events := target.Watch(ctx, iqkvs.WatchOptions{})
	received := make(chan iqkvs.Event, 64)
	go func() {
		defer close(received)

		advance2, finish2 := sequtil.Pull2(events)
		defer finish2()
		for {
			e, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil {
				return
			}
			received <- e

		}
		finish2()

	}()

	if err := target.LoadImage(ctx, bytes.NewReader(image)); err != nil {
		t.Fatal(err)
	}

	var got []iqkvs.Event
	deadline := time.After(2 * time.Second)
	settle := time.NewTimer(100 * time.Millisecond)
	defer settle.Stop()
collect:
	for {
		select {
		case e, open := <-received:
			if !open {
				break collect
			}
			got = append(got, e)
			settle.Reset(100 * time.Millisecond)
		case <-settle.C:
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
	if view := target.Snapshot(); view == nil {
		t.Skip("this table cannot take a snapshot, so it cannot be asked about an instant")
	} else {
		view.Release()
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
	if err := source.SetString(testutil.CleanupContext(f), "seed", "value"); err != nil {
		f.Fatal(err)
	}
	if err := source.SetTTL(testutil.CleanupContext(f), "seed-ttl", []byte("value"), time.Hour); err != nil {
		f.Fatal(err)
	}
	var buf bytes.Buffer
	if err := source.SaveImage(testutil.CleanupContext(f), &buf); err != nil {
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

		if err := st.LoadImage(ctx, bytes.NewReader(data)); err != nil {
			if after := contentsOf(t, st); !maps.Equal(after, before) {
				t.Fatalf("a refused image changed the store from %d entries to %d", len(before), len(after))
			}
			return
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

		if err == nil {
			if len(after) != n {
				t.Errorf("a %d entry image loaded cleanly but left the cache holding %d entries", n, len(after))
			}
		} else {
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
		}
		_ = target.Close()
	}

	if refused == 0 {
		t.Fatalf("no image from %v was refused by a cache bounded at %d, so this run never reached the refusal it exists to test",
			sizes, bound)
	}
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
			opErr, ok := errutil.AsType[*iqkvs.OpError](err)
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
