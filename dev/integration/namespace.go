package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// cleanupTimeout bounds the work a namespace does after its test has finished.
//
// The test's own context is cancelled before its cleanups run, so a cleanup
// that used it would be cancelled before it removed anything, and a cleanup
// with no deadline at all would hang a suite on a backend that stopped
// answering.
const cleanupTimeout = 30 * time.Second

// scanBatch is how many keys a cleanup asks for at a time. It is a round trip
// against a backend and a slice here, so it is neither one key nor all of them.
const scanBatch = 256

// Namespace is one test's region of a backend that every other test is also
// using.
//
// Integration tests share a server, and the only thing that keeps two of them
// from destroying each other's data is that each works inside a prefix nobody
// else uses and removes only what is under it. The prefix comes from
// [kvtest.UniquePrefix], which puts the test's name in it, so a key that
// survives a crash names the test that left it.
//
// The assertion at the end is the part that matters. A cleanup that failed
// quietly leaves the next run to discover the keys, usually as a conformance
// failure in a different test, so this reads the prefix back and fails the test
// that owned it.
type Namespace struct {
	prefix string
	store  iqkvs.Store

	mu   sync.Mutex
	keys []string
	seen map[string]bool
}

// NewNamespace gives the test a prefix of its own, and registers both the
// cleanup that empties it and the assertion that it is empty.
//
// The store must still be open when the test's cleanups run, so a test that
// closes its store in a cleanup of its own registers this one first: cleanups
// run in reverse order, so the namespace is emptied before the store goes.
func NewNamespace(tb testing.TB, store iqkvs.Store) *Namespace {
	tb.Helper()

	n := &Namespace{
		prefix: kvtest.UniquePrefix(tb),
		store:  store,
		seen:   map[string]bool{},
	}
	tb.Cleanup(func() { n.clean(tb) })
	return n
}

// Prefix returns the prefix this test owns.
func (n *Namespace) Prefix() string { return n.prefix }

// Key returns a key inside the namespace and remembers it.
//
// Remembering matters on a backend that cannot enumerate, memcached above all:
// there the cleanup has nothing to scan and the keys that went through here are
// the only ones it can remove or check. A test on such a backend that builds a
// key by concatenating the prefix itself gets no cleanup and no assertion for
// it, which is why this exists rather than a documented convention.
func (n *Namespace) Key(name string) string {
	key := n.prefix + name

	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.seen[key] {
		n.seen[key] = true
		n.keys = append(n.keys, key)
	}
	return key
}

// recorded returns the keys handed out so far.
func (n *Namespace) recorded() []string {
	n.mu.Lock()
	defer n.mu.Unlock()

	out := make([]string, len(n.keys))
	copy(out, n.keys)
	return out
}

// clean empties the namespace and then asserts that it is empty.
//
// The order is deliberate and so is the absence of an early return: the
// assertion runs whether or not the removal reported success, because a removal
// that succeeded and left something behind is exactly the failure this is here
// to catch, and a removal that failed may still have removed everything.
func (n *Namespace) clean(tb testing.TB) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	if err := n.remove(ctx); err != nil {
		tb.Errorf("clearing the namespace %q failed: %v", n.prefix, err)
	}

	remaining, err := n.remaining(ctx)
	if err != nil {
		tb.Errorf("reading the namespace %q back failed, so it is not known to be empty: %v", n.prefix, err)
		return
	}
	if len(remaining) > 0 {
		tb.Errorf("the namespace %q is not empty: %d key(s) survived the cleanup, the first being %q",
			n.prefix, len(remaining), remaining[0])
	}
}

// remove deletes what is under the prefix, and never anything else.
//
// Clear is not used at any point. It removes what the store holds, which on a
// shared backend is somebody else's data as well, and a test that reached for
// it once would be the reason the next person cannot run the suite against
// their own server.
func (n *Namespace) remove(ctx context.Context) error {
	if deleter, ok := iqkvs.FeaturesOf(n.store).PrefixDeleter(); ok {
		return deleter.DeletePrefix(ctx, n.prefix)
	}

	scanned, err := n.scan(ctx)
	if err != nil {
		return err
	}

	// What the scan found and what this namespace handed out, because they are
	// not the same set on either kind of store: a backend that cannot
	// enumerate finds nothing, and a backend whose scan may miss a key that
	// was present throughout, which several of them say in their descriptor,
	// can leave one behind on a run that only deleted what it saw.
	seen := make(map[string]bool, len(scanned))
	var first error
	for _, key := range scanned {
		seen[key] = true
	}
	for _, key := range n.recorded() {
		if !seen[key] {
			scanned = append(scanned, key)
		}
	}
	for _, key := range scanned {
		if err := n.store.Delete(ctx, key); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// remaining returns what is still under the prefix.
//
// On a store that enumerates, that is whatever is there, including a key the
// test wrote without asking for it. On a store that cannot, it is the keys this
// namespace handed out, which is the most that can be known without a scan.
func (n *Namespace) remaining(ctx context.Context) ([]string, error) {
	left, err := n.scan(ctx)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]bool, len(left))
	for _, key := range left {
		seen[key] = true
	}
	// Every key handed out is looked up as well as scanned for. A scan that may
	// miss one is the store's documented behaviour rather than a defect, and an
	// assertion that trusted it would pass on exactly the backends where a
	// leftover key is most likely.
	for _, key := range n.recorded() {
		if seen[key] {
			continue
		}
		_, found, err := n.store.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if found {
			left = append(left, key)
		}
	}
	return left, nil
}

// scan enumerates the prefix, or returns nothing on a store that cannot.
func (n *Namespace) scan(ctx context.Context) ([]string, error) {
	scanner, ok := iqkvs.FeaturesOf(n.store).Scanner()
	if !ok {
		return nil, nil
	}

	var keys []string
	for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{
		Prefix:    n.prefix,
		Unbounded: true,
		BatchSize: scanBatch,
	}) {
		if err != nil {
			return keys, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}
