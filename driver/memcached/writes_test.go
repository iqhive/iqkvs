package memcached

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestAWriteThatWasNotStoredIsNotReportedAsStored decides that this driver
// reads the reply to a write it put no condition on.
//
// It is the defect this driver family is known for: a set is the one command
// whose answer is always the same, so a driver that pipelines a batch and never
// looks at what came back passes every test anybody writes, until the day a
// server answers something else and a caller is told that a value they cannot
// read is there. No memcached refuses a plain set for any reason this driver
// can provoke, which is precisely why the in-process server has a switch that
// makes it, and why this is the only way the branch is reached at all.
//
// Both the single write and the batch are driven, because they read the reply
// in two different places and a check on one decides nothing about the other.
func TestAWriteThatWasNotStoredIsNotReportedAsStored(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()
			h.server.RefuseStores()

			t.Run("Set", func(t *testing.T) {
				err := store.Set(ctx, "refused-key-one", []byte("refused-payload-one"))
				if err == nil {
					t.Fatal("a write the server refused to store was reported as stored")
				}
				assertNoKeyOrValue(t, err, "refused-key-one", "refused-payload-one")
				if !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Errorf("a reply this driver cannot account for arrived as %v", err)
				}
			})

			t.Run("SetMany", func(t *testing.T) {
				err := store.SetMany(ctx, []iqkvs.SetItem{
					{Key: "refused-key-two", Value: []byte("refused-payload-two")},
					{Key: "refused-key-three", Value: []byte("refused-payload-three")},
				})
				if err == nil {
					t.Fatal("a batch the server refused to store was reported as stored")
				}
				assertNoKeyOrValue(t, err, "refused-key-two", "refused-payload-two")
			})
		})
	}
}

// assertNoKeyOrValue is the error-classification contract's rule, applied to the errors this file
// provokes: an error travels into a log and a key or a value in one is a
// disclosure nobody asked for.
func assertNoKeyOrValue(t *testing.T, err error, key, value string) {
	t.Helper()
	if strings.Contains(err.Error(), key) {
		t.Errorf("the error names the key: %v", err)
	}
	if strings.Contains(err.Error(), value) {
		t.Errorf("the error carries the value: %v", err)
	}
}

// TestAServerOutOfMemoryRefusedAWriteThatMayBeRetried decides what a caller is
// told when the server had no memory for a write.
//
// memcached answers a storage command it could not allocate the item for
// before storing anything, in each protocol's own words: a server started with
// -M does while it is full, until items are deleted or expire, and any server
// does for a moment when its eviction cannot free a slot. The write did not
// happen, so it is not ambiguous, and the same write succeeds once the server
// has room, so it may be retried after a pause. It was classified as never to
// be retried, which had a retry wrapper give up on a write that would have
// succeeded and a write-back tier drop writes it had acknowledged.
//
// The adapter is not a row: the maintained client reports the reply as a line
// it did not expect, which this driver cannot tell from any other such line,
// and classifies as unknown.
func TestAServerOutOfMemoryRefusedAWriteThatMayBeRetried(t *testing.T) {
	for _, protocol := range testProtocols() {
		if protocol == ProtocolAdapter {
			continue
		}
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()
			h.server.RunOutOfMemory(true)

			err := store.Set(ctx, "full-key", []byte("full-payload"))
			var opErr *iqkvs.OpError
			ok := errors.As(err, &opErr)
			if !ok {
				t.Fatalf("a write the server had no memory for produced %v rather than an operation error", err)
			}
			assertNoKeyOrValue(t, err, "full-key", "full-payload")
			if opErr.Kind != iqkvs.KindCapacity {
				t.Errorf("the refusal is classified as %v, want %v", opErr.Kind, iqkvs.KindCapacity)
			}
			if opErr.Retry != iqkvs.RetryBackoff {
				t.Errorf("the refusal carries retry class %v, want %v", opErr.Retry, iqkvs.RetryBackoff)
			}
			if opErr.Ambiguous {
				t.Error("a write the server refused before storing it is reported as one that may have been applied")
			}
			if !iqkvs.IsRetryable(err) {
				t.Error("a write the server will take once it has room is reported as not worth retrying")
			}
			if h.server.Len() != 0 {
				t.Fatal("the fake server stored a write it refused, so this test decides nothing")
			}

			h.server.RunOutOfMemory(false)
			if err := store.Set(ctx, "full-key", []byte("full-payload")); err != nil {
				t.Errorf("the same write failed once the server had room: %v", err)
			}
		})
	}
}

// TestEveryOutOfMemoryReplyIsFullForNow holds each of memcached's replies that
// it had no memory to the same classification, and the one refusal beside them
// that is not about memory to its own.
//
// An item that is too large for the server is refused before it is stored as
// well, and the same item is refused again however long a caller waits, so it
// stays never to be retried.
func TestEveryOutOfMemoryReplyIsFullForNow(t *testing.T) {
	for _, row := range []struct {
		text  string
		kind  iqkvs.ErrorKind
		retry iqkvs.RetryClass
	}{
		{"out of memory storing object", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"out of memory", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"out of memory writing get response", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"out of memory reading request", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"Out of memory allocating item", iqkvs.KindCapacity, iqkvs.RetryBackoff},
		{"object too large for cache", iqkvs.KindInternal, iqkvs.RetryNever},
	} {
		t.Run(row.text, func(t *testing.T) {
			// The server answered, so whether the request had been written is
			// settled, and the classification does not depend on what the
			// caller assumed about it.
			for _, sent := range []bool{true, false} {
				got := classify(&ServerError{Text: row.text}, true, sent)
				if got.Kind != row.kind || got.Retry != row.retry || got.Ambiguous {
					t.Errorf("classified as %v, retry class %v, ambiguous %v; want %v, %v, not ambiguous",
						got.Kind, got.Retry, got.Ambiguous, row.kind, row.retry)
				}
			}
		})
	}
}
