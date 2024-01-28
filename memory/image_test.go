package memory_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"hash/crc32"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// contentsOf reads everything the store can show a caller, so that a test can
// state "unchanged" as one comparison rather than key by key.
func contentsOf(tb testing.TB, st *memory.ReadMostly) map[string]string {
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

func saveImage(tb testing.TB, st *memory.ReadMostly) []byte {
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

	count := 200
	for i := 0; i < count; i++ {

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

	count2 := 10
	for i := 0; i < count2; i++ {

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

	count3 := 50
	for i := 0; i < count3; i++ {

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
		image := image
		{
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
}

// The property: a store configured to hold less than the image refuses the
// image whole. Loading as much as fits would leave a store whose contents match
// no image anybody wrote, and the caller would have to compare counts to find
// out.
func TestAnImageBiggerThanTheStoreIsRefusedWhole(t *testing.T) {
	clock := kvtest.NewClock()
	ctx := testutil.CleanupContext(t)

	source := newImageStore(t, imageConfig(clock))

	count4 := 5
	for i := 0; i < count4; i++ {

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

	count5 := 5
	for i := 0; i < count5; i++ {

		if err := source.SetString(ctx, "new"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}

	}

	image := saveImage(t, source)

	target := newImageStore(t, imageConfig(clock))

	count6 := 5
	for i := 0; i < count6; i++ {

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

		count7 := keys
		for i := 0; i < count7; i++ {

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

			count8 := keys
			for i := 0; i < count8; i++ {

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

	count9 := 40
	for i := 0; i < count9; i++ {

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

		count10 := 4
		for i := 0; i < count10; i++ {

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

// A cache store is whichever of the two bounded front ends a test is exercising.
//
// The two constructors resolve to the same table today, so every property below
// is asserted against both rather than against whichever one was written first:
// that is what would catch one of them being wired differently, which is the
// only way they could ever disagree.
type cacheStore interface {
	iqkvs.Store

	SetString(ctx context.Context, key, value string) error
	GetString(ctx context.Context, key string) (string, bool, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error]
	Len(ctx context.Context) (int64, error)
	Descriptor() iqkvs.Descriptor
	Stats() iqkvs.Stats
}

// caches returns one store from each bounded constructor, built alike.
//
// It is a function rather than a table for the reason the package's own
// EngineKinds is: a package-level slice is mutable global state whatever the
// intention, and a test that appended to it would change what every later test
// saw.
func caches(cfg memory.Config) []struct {
	name  string
	store cacheStore
} {
	return []struct {
		name  string
		store cacheStore
	}{
		{"read-mostly", memory.NewReadMostlyCache(cfg)},
		{"balanced", memory.NewBalancedCache(cfg)},
	}
}

// oneShard is the configuration every counting test below uses.
//
// A single shard is what makes the arithmetic exact. The bound is divided
// across the shards, so with the default shard count a store bounded at eight
// entries holds at most one entry in each of sixty-four shards, and how many
// evictions a run of writes causes then depends on how the hash spread the keys.
// With one shard, a write that finds the shard full evicts exactly one entry,
// so the number of evictions is the number of writes past the bound and a test
// can assert it rather than assert that it is roughly right.
func oneShard(maxEntries int64) memory.Config {
	return memory.Config{Shards: 1, MaxEntries: maxEntries}
}

func key(i int) string { return "k" + strconv.Itoa(i) }

// A bounded store evicts to make room; it does not refuse the write. That
// distinction is the whole of bounded mode, and it is not free to get right:
// the store's own admission gate refuses a new entry once the store holds
// MaxEntries of them, it fires inside the same shard lock and before the table
// is ever asked to make room, and a cache that left it switched on would reject
// every new key while its policy sat underneath with victims to offer. Counting
// the rejections as well as the evictions is what tells the two apart, because
// a store that rejected everything past the bound would also report the right
// number of entries.
func TestACacheEvictsRatherThanRefusingAWriteAtItsBound(t *testing.T) {
	t.Parallel()

	const bound, writes = 8, 20

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx := context.Background()

				count := writes
				for i := 0; i < count; i++ {

					if err := c.store.SetString(ctx, key(i), "v"); err != nil {
						t.Fatalf("write %d of %d was refused: %v", i+1, writes, err)
					}

				}

				st := c.store.Stats()
				if st.Rejected != 0 {
					t.Errorf("the store rejected %d writes; a cache makes room instead of refusing", st.Rejected)
				}
				if want := uint64(writes - bound); st.Evicted != want {
					t.Errorf("the store evicted %d entries, want %d: every write past the bound displaces exactly one",
						st.Evicted, want)
				}

				n, err := c.store.Len(ctx)
				if err != nil {
					t.Fatalf("Len: %v", err)
				}
				if n != bound {
					t.Errorf("the store holds %d entries, want %d: the bound is the promise", n, bound)
				}
			})
		}
	}
}

// An overwrite is not a new entry, so a full cache must absorb one without
// discarding anything. Getting this wrong would make a store that rewrites the
// same small key set churn through its contents while never exceeding its
// bound, and the entry count would look perfectly healthy throughout.
func TestOverwritingAKeyInAFullCacheEvictsNothing(t *testing.T) {
	t.Parallel()

	const bound = 8

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx := context.Background()

				count2 := bound
				for i := 0; i < count2; i++ {

					if err := c.store.SetString(ctx, key(i), "v"); err != nil {
						t.Fatalf("filling the store: %v", err)
					}

				}

				if got := c.store.Stats().Evicted; got != 0 {
					t.Fatalf("filling the store to its bound evicted %d entries, want none", got)
				}

				for remaining := 3; remaining > 0; remaining-- {

					count3 := bound
					for i := 0; i < count3; i++ {

						if err := c.store.SetString(ctx, key(i), "w"); err != nil {
							t.Fatalf("overwriting: %v", err)
						}

					}

				}

				if got := c.store.Stats().Evicted; got != 0 {
					t.Errorf("rewriting the keys already stored evicted %d entries, want none", got)
				}

				count4 := bound
				for i := 0; i < count4; i++ {

					v, ok, err := c.store.GetString(ctx, key(i))
					if err != nil || !ok {
						t.Fatalf("%s is gone after being rewritten (ok=%v, err=%v)", key(i), ok, err)
					}
					if v != "w" {
						t.Errorf("%s reads back %q, want the rewritten value", key(i), v)
					}

				}

			})
		}
	}
}

// The descriptor is how a caller who cannot lose a key finds out, and the three
// fields bounded mode changes are the three this checks. A store arrives in a
// program of any size as an iqkvs.Store from somewhere else, so the constructor's
// name is not available at the point where the decision has to be made.
func TestACacheDescribesItselfAsACacheThatMayEvict(t *testing.T) {
	t.Parallel()

	const bound = 512

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				d := c.store.Descriptor()

				if d.Retention != iqkvs.MayEvict {
					t.Errorf("retention is %v, want %v: this store discards entries on its own",
						d.Retention, iqkvs.MayEvict)
				}
				if d.Profile != iqkvs.ProfileCache {
					t.Errorf("profile is %v, want %v: values may disappear through intentional eviction",
						d.Profile, iqkvs.ProfileCache)
				}
				if d.Limits.MaxEntries != bound {
					t.Errorf("the published entry limit is %d, want %d: a bound that is kept but not "+
						"published is one a caller cannot plan against", d.Limits.MaxEntries, bound)
				}
				if d.Capabilities&iqkvs.CapSnapshot != 0 {
					t.Error("the descriptor claims snapshots, which the evicting table cannot produce")
				}
			})
		}
	}
}

// iqkvs.Require is the mechanism a caller who requires no eviction uses, and it
// reads the descriptor rather than the method set. This checks both directions,
// because a check that only ever fails would also pass if the requirement were
// never satisfiable.
func TestRequireNoEvictionRefusesACacheAndAcceptsAnUnboundedStore(t *testing.T) {
	t.Parallel()

	req := iqkvs.Requirements{NoEviction: true}

	for _, c := range caches(oneShard(512)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				err := iqkvs.Require(c.store, req)
				if err == nil {
					t.Fatal("a caller who requires no eviction was handed an evicting store without being told")
				}
				if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
					t.Errorf("the refusal is %v, which does not unwrap to ErrRequirementsNotMet", err)
				}
			})
		}
	}

	for _, s := range []struct {
		name  string
		store iqkvs.Store
	}{
		{"read-mostly", memory.NewReadMostly(memory.Config{})},
		{"balanced", memory.NewBalanced(memory.Config{})},
	} {
		s := s
		{
			t.Run("unbounded/"+s.name, func(t *testing.T) {
				if err := iqkvs.Require(s.store, req); err != nil {
					t.Errorf("a store that never evicts was refused: %v", err)
				}
			})
		}
	}
}

// A caller who leaves the bound and the policy unset has still asked for a
// cache, because that is what the constructor's name means, so both are filled
// in rather than demanded. What matters is that the store runs the policy its
// descriptor names and keeps the bound its descriptor publishes: a store that
// defaulted the two independently could report one and keep the other.
func TestACacheFillsInTheBoundAndThePolicyItWasNotGiven(t *testing.T) {
	t.Parallel()

	for _, c := range caches(memory.Config{}) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				d := c.store.Descriptor()
				if d.Limits.MaxEntries != bounded.DefaultMaxEntries {
					t.Errorf("the published entry limit is %d, want the table's own default of %d",
						d.Limits.MaxEntries, bounded.DefaultMaxEntries)
				}
				if !strings.Contains(d.Implementation, bounded.DefaultPolicy) {
					t.Errorf("the implementation is %q, which does not name the default policy %q",
						d.Implementation, bounded.DefaultPolicy)
				}
			})
		}
	}
}

// A cache constructor and a non-evicting engine are a caller who has asked for
// two incompatible things, and the failure has to be at construction. A store
// that quietly kept every key while its descriptor said it might drop them
// would be wrong in the one direction nobody checks for.
func TestACacheConstructorRefusesANonEvictingEngine(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		build func(memory.Config)
	}{
		{"read-mostly", func(cfg memory.Config) { memory.NewReadMostlyCache(cfg) }},
		{"balanced", func(cfg memory.Config) { memory.NewBalancedCache(cfg) }},
	} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				defer func() {
					if recover() == nil {
						t.Error("a cache constructor accepted an engine that never evicts")
					}
				}()
				tc.build(memory.Config{Engine: memory.EngineStriped, MaxEntries: 8})
			})
		}
	}
}

// --- eviction on the watch stream -------------------------------------------

// An eviction is not a deletion and not an expiry. A subscriber that saw a
// deletion would conclude somebody asked for the key to go, which is the
// opposite of what happened: the key was not supposed to go away, and it did.
//
// Exactly once per evicted entry is the property, so this checks the count
// against what the store says it evicted and checks the keys against what is
// actually missing. A count alone would pass if one entry were announced twice
// and another not at all.
func TestEvictionReachesTheWatchStreamOncePerEvictedEntry(t *testing.T) {
	t.Parallel()

	const bound, writes = 8, 20

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				// Subscribing registers the subscriber before Watch returns, so
				// every event below is published into a ring that already exists.
				// The buffer is larger than the run so that nothing is dropped:
				// this test is about what is published, not about what a slow
				// subscriber loses.
				seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 4 * writes})

				count5 := writes
				for i := 0; i < count5; i++ {

					if err := c.store.SetString(ctx, key(i), "v"+strconv.Itoa(i)); err != nil {
						t.Fatalf("write %d: %v", i+1, err)
					}

				}

				// One put per write, and one eviction per write past the bound.
				events := drain(ctx, t, seq, writes+(writes-bound))

				evicted := map[string]int{}
				for _, e := range events {
					switch e.Type {
					case iqkvs.EventEvict:
						evicted[e.Key]++
						if len(e.Prev) == 0 {
							t.Errorf("the eviction of %s carried no previous value, so a subscriber "+
								"cannot see what it lost", e.Key)
						}
					case iqkvs.EventDelete, iqkvs.EventExpire:
						t.Errorf("%s was reported as %v; an entry the policy chose is an eviction",
							e.Key, e.Type)
					case iqkvs.EventPut, iqkvs.EventLagged, iqkvs.EventReset, iqkvs.EventResyncRequired:
					}
				}

				if got := uint64(len(evicted)); got != c.store.Stats().Evicted {
					t.Errorf("%d keys were announced as evicted but the store evicted %d",
						got, c.store.Stats().Evicted)
				}
				for k, n := range evicted {
					if n != 1 {
						t.Errorf("%s was announced as evicted %d times, want once", k, n)
					}
				}

				count6 :=

					// The announcement and the store must agree about which keys went.
					writes
				for i := 0; i < count6; i++ {

					_, present, err := c.store.GetString(ctx, key(i))
					if err != nil {
						t.Fatalf("reading back %s: %v", key(i), err)
					}
					if _, announced := evicted[key(i)]; announced == present {
						t.Errorf("%s: present=%v but announced as evicted=%v", key(i), present, announced)
					}

				}

			})
		}
	}
}

// The batch path is a second copy of the reasoning the single-key path already
// got right, and in this package a defect that lives only in a batch path has
// been found four separate times. An atomic batch does not evict through the
// same code as a single write does: it prices the whole plan first and reserves
// room for all of it at once, so the eviction that a batch causes has its own
// call site and needs its own test.
func TestEvictionFromABatchReachesTheWatchStream(t *testing.T) {
	t.Parallel()

	const bound, added = 8, 4

	for _, atomicBatch := range []bool{false, true} {
		atomicBatch := atomicBatch
		{
			name := "SetMany"
			if atomicBatch {
				name = "AtomicSetMany"
			}
			t.Run(name, func(t *testing.T) {
				for _, c := range caches(oneShard(bound)) {
					c := c
					{
						t.Run(c.name, func(t *testing.T) {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()

							count7 :=

								// The store is filled one key at a time, so that every
								// eviction the batch causes is the batch's own.
								bound
							for i := 0; i < count7; i++ {

								if err := c.store.SetString(ctx, key(i), "v"); err != nil {
									t.Fatalf("filling the store: %v", err)
								}

							}

							if got := c.store.Stats().Evicted; got != 0 {
								t.Fatalf("filling the store to its bound evicted %d entries, want none", got)
							}

							seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 64})

							items := make([]iqkvs.SetItem, added)
							for i := range items {
								items[i] = iqkvs.SetItem{Key: key(bound + i), Value: []byte("b")}
							}
							write := c.store.SetMany
							if atomicBatch {
								write = c.store.AtomicSetMany
							}
							if err := write(ctx, items); err != nil {
								t.Fatalf("the batch was refused: %v", err)
							}

							events := drain(ctx, t, seq, added+added)

							evicted := map[string]int{}
							for _, e := range events {
								if e.Type == iqkvs.EventEvict {
									evicted[e.Key]++
								}
							}
							if len(evicted) != added {
								t.Errorf("the batch added %d keys to a full store and announced %d evictions, want %d",
									added, len(evicted), added)
							}
							for k, n := range evicted {
								if n != 1 {
									t.Errorf("%s was announced as evicted %d times, want once", k, n)
								}
							}
							if got := c.store.Stats().Evicted; got != uint64(added) {
								t.Errorf("the store counted %d evictions, want %d", got, added)
							}
						})
					}
				}
			})
		}
	}
}

// Concurrent writers are what the bound has to hold under, and the callback that
// publishes an eviction runs inside the shard's write lock while the subscriber
// reads from another goroutine. This exists mainly to be run under the race
// detector: the assertion at the end is weak on purpose, because with several
// writers no exact count is available, and the property that matters here is
// that the bound holds and nothing races.
func TestACacheKeepsItsBoundUnderConcurrentWriters(t *testing.T) {
	t.Parallel()

	const bound, writers, each = 64, 8, 200

	for _, c := range caches(memory.Config{Shards: 4, MaxEntries: bound}) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true})
				watching := make(chan struct{})
				go func() {
					defer close(watching)

					advance, finish := sequtil.

						// Draining is the point: a subscriber that never reads
						// would only exercise the ring overflowing.
						Pull2(seq)
					defer finish()
					for {
						_, _, available := advance()
						if !available {
							break
						}
						{

							_ = 0
						}
					}
					finish()

				}()

				var wg sync.WaitGroup

				count8 := writers
				for w := 0; w < count8; w++ {
					w := w
					wg.Add(1)
					go func() {
						defer wg.Done()

						count9 := each
						for i := 0; i < count9; i++ {

							if err := c.store.SetString(ctx, key(w*each+i), "v"); err != nil {
								t.Errorf("writer %d: %v", w, err)
								return
							}

						}

					}()

				}

				wg.Wait()
				cancel()
				<-watching

				n, err := c.store.Len(context.Background())
				if err != nil {
					t.Fatalf("Len: %v", err)
				}
				if n > bound {
					t.Errorf("the store holds %d entries, above its bound of %d", n, bound)
				}
				if got := c.store.Stats().Evicted; got == 0 {
					t.Error("writing far more keys than the bound evicted nothing")
				}
			})
		}
	}
}

// drain reads want events from a subscription, or fails.
//
// It stops at want rather than reading to the end because a live subscription
// has no end: the alternative is waiting for a timeout on every call, which
// would put seconds into a test that has nothing to wait for.
func drain(ctx context.Context, t *testing.T, seq iqkvs.PairVisitor[iqkvs.Event, error], want int) []iqkvs.Event {
	t.Helper()

	events := make([]iqkvs.Event, 0, want)

	advance2, finish2 := sequtil.Pull2(seq)
	defer finish2()
	for {
		e, err, available2 := advance2()
		if !available2 {
			break
		}

		if err != nil {
			t.Fatalf("the subscription failed after %d of %d events: %v", len(events), want, err)
		}
		if e.Type == iqkvs.EventLagged {
			t.Fatalf("the subscriber lost %d events; the buffer is too small for this test", e.Dropped)
		}
		events = append(events, e)
		if len(events) == want {
			return events
		}

	}
	finish2()

	if err := ctx.Err(); err != nil {
		t.Fatalf("only %d of %d events arrived before the subscription ended: %v", len(events), want, err)
	}
	t.Fatalf("the subscription ended after %d of %d events", len(events), want)
	return nil
}
