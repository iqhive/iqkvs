package redis

import (
	"context"
	"strconv"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// nativeCAS is candidate (e): the server's own comparison, with no version.
//
// It is the only candidate that is one command with no program and no
// transaction, and the only one that cannot give a caller a version token: the
// modifier compares what is stored with what the caller passes, and the server
// keeps nothing else. That is the trade the descriptor states, and it is why
// this mode refuses [WithVersioning] rather than inventing a token.
type nativeCAS struct {
	base  *Store
	stats *casCounters
}

// newNativeCAS builds candidate (e). The caller has already established that
// the server has the modifier, because the probe read the server's own
// documentation of SET.
func newNativeCAS(s *Store) *nativeCAS {
	return &nativeCAS{base: s, stats: &casCounters{}}
}

func (n *nativeCAS) mode() CASMode          { return CASNative }
func (n *nativeCAS) versioned() bool        { return false }
func (n *nativeCAS) reserves() bool         { return false }
func (n *nativeCAS) counters() *casCounters { return n.stats }

// support is native: the server performs the comparison and the write as one
// command, which is what the level means.
func (n *nativeCAS) support() iqkvs.SupportLevel { return iqkvs.Native }

// native names the command a swap becomes.
func (n *nativeCAS) native() string { return "SET with IFEQ" }

// valueOverhead is nothing: the value is stored as the caller gave it.
func (n *nativeCAS) valueOverhead(int) int { return 0 }

// decode is the identity.
func (n *nativeCAS) decode(stored []byte) ([]byte, error) { return stored, nil }

// reserved is never: this candidate writes no keys of its own.
func (n *nativeCAS) reserved(string) bool { return false }

// companions are none.
func (n *nativeCAS) companions([]string) []string { return nil }

// load reads a key. The version is always zero, because this candidate keeps
// none, and no store shape built on it exposes one.
func (n *nativeCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, n.base, repPlain, n.stats, key)
}

// store writes one key through the store's own commands.
func (n *nativeCAS) store(ctx context.Context, w casWrite) (casWritten, error) {
	return plainStore(ctx, n.base, n.stats, w)
}

// storeMany writes a batch through the store's own commands.
func (n *nativeCAS) storeMany(ctx context.Context, _ iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	return plainStoreMany(ctx, n.base, n.stats, items, atomic)
}

// swap replaces a value only if the value already stored is the expected one.
//
// The reply is the whole of the answer: the server writes and answers OK when
// the comparison held, and answers nothing at all when it did not, which is the
// same nil reply a conditional SET gives. An absent key matches no value,
// including the empty one, because there is nothing to compare with.
func (n *nativeCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	command := n.base.client.B().Arbitrary("SET").Keys(r.key).
		Args(rueidis.BinaryString(r.value), nativeCompareToken, rueidis.BinaryString(r.expectedValue))
	switch {
	case r.expiry > 0:
		command = command.Args("PX", strconv.FormatInt(r.expiry, 10))
	case r.keepExpiry:
		command = command.Args("KEEPTTL")
	}

	n.stats.trip()
	err := n.base.client.Do(ctx, command.Build()).Error()
	switch {
	case isMiss(err):
		return false, 0, nil
	case err != nil:
		return false, 0, n.base.wrap(r.op, err, true, true)
	}
	n.stats.stored(len(r.value), 0)
	return true, 0, nil
}

// drop is never reached: a store over this candidate exposes no version, so
// nothing can ask for a delete conditioned on one. It is here because the seam
// is one interface, and it refuses rather than pretending.
func (n *nativeCAS) drop(context.Context, string, int64) (bool, error) {
	return false, nil
}
