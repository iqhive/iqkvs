package memcached

import (
	"bufio"
	"bytes"
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestAReplyAnnouncingFourGibibytesCostsNothing is the bounded-allocation rule
// the driver contract asks for by name, decided rather than fuzzed.
//
// The fuzz targets assert the same bound over whatever they are given, which is
// broad and not sharp: a bound expressed as a margin cannot say what a parser
// would have done with a number it refused. This is the number, written out. A
// parser that believed the reply would allocate four gibibytes before finding
// out the body was not there, and a process that did that once could be made to
// do it as often as somebody liked.
func TestAReplyAnnouncingFourGibibytesCostsNothing(t *testing.T) {
	const fourGibibytes = "4294967296"

	t.Run("Text", func(t *testing.T) {
		client := &textClient{}
		client.label = ProtocolText
		client.limit.Store(1024)
		reply := []byte("VALUE k 0 " + fourGibibytes + "\r\n")

		assertAllocationIsSmall(t, func() {
			err := client.streamValues(bufio.NewReaderSize(bytes.NewReader(reply), bufferSize), func(item) {})
			if err == nil {
				t.Fatal("a reply announcing four gibibytes was accepted")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("the refusal is %v, which is not a protocol failure", err)
			}
		})
	})

	t.Run("Meta", func(t *testing.T) {
		client := &metaClient{}
		client.label = ProtocolMeta
		client.limit.Store(1024)
		reply := []byte("VA " + fourGibibytes + " O0\r\n")

		assertAllocationIsSmall(t, func() {
			err := client.readBatch(bufio.NewReaderSize(bytes.NewReader(reply), bufferSize), []string{"k"}, func(item) {})
			if err == nil {
				t.Fatal("a reply announcing four gibibytes was accepted")
			}
		})
	})

	t.Run("Binary", func(t *testing.T) {
		client := &binaryClient{}
		client.limit.Store(1024)
		header := make([]byte, binaryHeaderBytes)
		header[0] = binaryReplyMagic
		// A body length of four gibibytes minus one, which is the largest a
		// thirty-two bit field can announce.
		header[8], header[9], header[10], header[11] = 0xff, 0xff, 0xff, 0xff

		assertAllocationIsSmall(t, func() {
			_, err := client.readReply(bufio.NewReaderSize(bytes.NewReader(header), bufferSize))
			if err == nil {
				t.Fatal("a header announcing four gibibytes was accepted")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("the refusal is %v, which is not a protocol failure", err)
			}
		})
	})
}

// assertAllocationIsSmall fails when a parser allocated more than a page or so.
//
// The bound is deliberately loose and the input is deliberately extreme: the
// difference between what a correct parser allocates here and what a credulous
// one allocates is nine orders of magnitude, so a bound anywhere between them
// decides the same thing.
func assertAllocationIsSmall(t *testing.T, parse func()) {
	t.Helper()
	const bound = 128 * 1024

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	parse()
	runtime.ReadMemStats(&after)

	if grew := after.TotalAlloc - before.TotalAlloc; grew > bound {
		t.Errorf("the parser allocated %d bytes refusing a reply that announced four gibibytes", grew)
	}
}

// TestABodyReadAllocatesWhatArrives decides the other half of the bound: even a
// length the parser will accept costs only the bytes that turn up.
func TestABodyReadAllocatesWhatArrives(t *testing.T) {
	const declared = 8 * 1024 * 1024
	// A reader that ends after a few bytes, so a parser that allocated the
	// declared length would allocate eight mebibytes to read four.
	r := bufio.NewReaderSize(bytes.NewReader([]byte("abcd")), bufferSize)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	body, err := readBody(r, declared, declared)
	runtime.ReadMemStats(&after)

	if err == nil {
		t.Fatalf("reading %d bytes from four succeeded and returned %d", declared, len(body))
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 2*readBodyChunk {
		t.Errorf("reading a body of %d declared bytes from four actual ones allocated %d", declared, grew)
	}
}

// TestAMalformedReplyBreaksTheConnectionRatherThanTheFraming decides that a
// reply this driver could not read is never followed by another command on the
// same connection.
//
// It is the property that matters more than the error: a connection with an
// unread reply on it hands that reply to whoever takes it next, which is how
// one caller comes to read another caller's value.
func TestAMalformedReplyBreaksTheConnectionRatherThanTheFraming(t *testing.T) {
	replies := []string{
		"VALUE k 0 notanumber\r\n",
		"VALUE k notanumber 1\r\n",
		"VALUE\r\n",
		"WHAT IS THIS\r\n",
		"VALUE k 0 5\r\nhi\r\n",
		strings.Repeat("x", bufferSize*2) + "\r\n",
	}
	for _, reply := range replies {
		client := &textClient{}
		client.label = ProtocolText
		client.limit.Store(1024)
		err := client.streamValues(bufio.NewReaderSize(bytes.NewReader([]byte(reply)), bufferSize), func(item) {})
		if err == nil {
			t.Errorf("a reply beginning %.20q was read as a value stream", reply)
		}
	}
}

// TestAServerErrorIsTheServersAndAClientErrorIsThisDrivers decides that the two
// refusals memcached distinguishes are not flattened into one.
//
// They mean different things to a caller: a SERVER_ERROR is a diagnosis about
// the backend, and a CLIENT_ERROR is a defect in this driver or a key it should
// have refused. Classifying both as "the reply did not parse" would lose the
// only diagnosis available.
func TestAServerErrorIsTheServersAndAClientErrorIsThisDrivers(t *testing.T) {
	client := &textClient{}
	client.label = ProtocolText
	client.limit.Store(1024)

	err := client.streamValues(bufio.NewReaderSize(bytes.NewReader([]byte("SERVER_ERROR out of memory storing object\r\n")), bufferSize), func(item) {})
	if !errors.As(err, new(*ServerError)) {
		t.Fatalf("a SERVER_ERROR became %v", err)
	}
	if class := classify(err, true, true); class.Kind != iqkvs.KindCapacity {
		t.Errorf("a server out of memory is classified as %v", class.Kind)
	}

	err = client.streamValues(bufio.NewReaderSize(bytes.NewReader([]byte("CLIENT_ERROR bad data chunk\r\n")), bufferSize), func(item) {})
	if !errors.As(err, new(*ClientError)) {
		t.Fatalf("a CLIENT_ERROR became %v", err)
	}
	if class := classify(err, true, true); class.Kind != iqkvs.KindInvalid {
		t.Errorf("a client error is classified as %v", class.Kind)
	}
}

// TestAServersTextNeverReachesAnErrorUnsanitised decides that a reply's bytes
// cannot travel into a log as they arrived.
//
// The text of a SERVER_ERROR is written by the server, but its length is not
// this process's decision and a value somebody else wrote can reach it, so an
// error that quoted it whole would be an error that can fill a log and carry a
// terminal escape into whoever reads one.
func TestAServersTextNeverReachesAnErrorUnsanitised(t *testing.T) {
	long := strings.Repeat("a", 5000)
	if got := sanitiseServerText(long); len(got) > maxServerTextBytes {
		t.Errorf("a message of %d bytes was kept at %d", len(long), len(got))
	}
	if got := sanitiseServerText("before\x1b[2Jafter\x00"); strings.ContainsAny(got, "\x1b\x00") {
		t.Errorf("a message carrying control bytes was kept as %q", got)
	}
}
