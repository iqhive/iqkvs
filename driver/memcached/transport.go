package memcached

import (
	"context"
	"errors"
	"time"
)

// writeMode is which of memcached's storage commands a write becomes.
//
// They are one seam rather than five methods because the difference between
// them is one token in three of the four protocols, and a driver with five
// methods per protocol would write the framing five times per protocol.
type writeMode uint8

// The storage modes.
const (
	// modeSet stores the value whether or not the key was there.
	modeSet writeMode = iota
	// modeAdd stores it only when the key was absent, which is Create.
	modeAdd
	// modeReplace stores it only when the key was present, which is Replace.
	modeReplace
)

// writeRequest is one storage command.
//
// The key is the encoded key, which is what goes on the wire. Encoding happens
// once, in the store, so that the selector and the four protocols all see the
// same bytes and a key cannot be routed by one spelling and stored under
// another.
type writeRequest struct {
	key    string
	value  []byte
	flags  uint32
	expiry int64
	mode   writeMode
	// cas conditions the write on the item not having changed. It is read only
	// when useCAS is set, because zero is a legal token to the protocol and
	// means "no condition" to this driver, and conflating the two would turn a
	// conditional write into an unconditional one.
	cas    uint64
	useCAS bool
}

// writeOutcome is everything a storage command answered.
//
// The token is part of the answer rather than something to be read back
// afterwards: the portable compare-and-swap returns the version it produced,
// and a driver that read it in a second command would be reporting a version
// somebody else may already have replaced.
type writeOutcome struct {
	result writeResult
	// cas is the token the write produced, and is zero on the protocols that
	// do not return one. A store that claims no version never reads it.
	cas uint64
}

// writeResult is what the server said about a storage command.
//
// Four outcomes rather than an error, because three of them are answers to the
// caller's question rather than failures: a Create that found the key is a
// false, not an error, and a compare-and-swap that lost is a false as well.
type writeResult uint8

// The storage outcomes.
const (
	// writeStored is success.
	writeStored writeResult = iota
	// writeNotStored is a condition that did not hold: an add on a key that
	// exists, or a replace on one that does not.
	writeNotStored
	// writeConflict is a compare-and-swap whose token did not match.
	writeConflict
	// writeMissing is a compare-and-swap on a key that is no longer there.
	writeMissing
)

// item is one value as the server returned it.
type item struct {
	// key is the key as the server echoed it, which is the encoded spelling.
	key   string
	value []byte
	flags uint32
	// cas is the compare-and-swap token, zero when the protocol did not return
	// one or when it was not asked for.
	cas uint64
}

// counterRequest is one arithmetic command.
type counterRequest struct {
	key   string
	delta uint64
	// down selects decrement, which memcached floors at zero rather than
	// letting it go negative.
	down bool
	// create asks the server to make the key when it is absent, which only the
	// meta protocol can do in the same command.
	create  bool
	initial uint64
	expiry  int64
}

// serverStats is one server's answer to a stats command.
type serverStats struct {
	// address names the server, so that a failure or a missing setting can be
	// attributed to one of several.
	address string
	fields  map[string]string
}

// protocolFeatures says what one protocol can express.
//
// It is what the descriptor is built from, so a store never has a method for an
// operation its protocol cannot perform and never advertises one. The four
// values of this struct are the whole of the difference between the four
// variants, which is the claim MAPPING.md's per-protocol table holds to the
// running stores.
type protocolFeatures struct {
	// exists means the protocol can ask whether a key is there without
	// transferring the value. Only the meta protocol can: section 16 forbids
	// answering it with a read whose value is thrown away, so the others do
	// not advertise it at all.
	exists bool
	// remaining means the protocol can read an item's remaining expiry.
	remaining bool
	// casWrite means a storage command can be conditioned on a token.
	casWrite bool
	// casDelete means a delete can be conditioned on a token. It is separate
	// from casWrite because the classic text protocol has the first and not
	// the second, and the portable compare-and-swap interface needs both.
	casDelete bool
	// counterCreate means one arithmetic command can create the key and set
	// its expiry, which is what saves the emulated creation path a round trip
	// and a race.
	counterCreate bool
	// stats means the protocol can issue the read-only diagnostics of section
	// 4 itself, rather than needing the helper.
	stats bool
}

// transport is the seam the four protocol implementations sit behind.
//
// It is deliberately narrow and deliberately not the portable interface. What
// goes through it is the shape of a memcached command: an encoded key, an
// exptime token, a flags word and a compare-and-swap token. Everything
// portable, which is validation, expiry conversion, counter arithmetic, error
// classification and the descriptor, is above it and written once, which is
// what stops four protocols becoming four drivers.
type transport interface {
	// protocol names the implementation, for the descriptor and for errors.
	protocol() Protocol
	// features says what this protocol can express.
	features() protocolFeatures

	// get reads one key. withCAS asks for the compare-and-swap token, which
	// costs an extra command in the classic text protocol and nothing in the
	// others.
	get(ctx context.Context, key string, withCAS bool) (item, bool, error)
	// getMany reads several keys, grouping them by server and pipelining each
	// group. It reports each item through the callback rather than returning a
	// map, so that the caller can fill its own result slice without a second
	// allocation per key.
	getMany(ctx context.Context, keys []string, fn func(item)) error
	// write performs one storage command.
	write(ctx context.Context, r writeRequest) (writeOutcome, error)
	// remove deletes one key, optionally conditioned on a token.
	remove(ctx context.Context, key string, cas uint64, useCAS bool) (writeResult, error)
	// touch sets an item's expiry without transferring it.
	touch(ctx context.Context, key string, expiry int64) (bool, error)
	// getAndTouch reads an item and sets its expiry in one command.
	getAndTouch(ctx context.Context, key string, expiry int64) (item, bool, error)
	// counter performs one arithmetic command.
	counter(ctx context.Context, r counterRequest) (uint64, bool, error)
	// exists reports whether a key is there, and is called only when
	// [protocolFeatures.exists] is set.
	exists(ctx context.Context, key string) (bool, error)
	// remaining reads an item's remaining expiry and the token that went with
	// it, and is called only when [protocolFeatures.remaining] is set. The
	// token comes back with the expiry because the one caller of this needs
	// both and reading them in two commands would read two different states of
	// the same item.
	remaining(ctx context.Context, key string) (ttl time.Duration, persistent bool, cas uint64, found bool, err error)

	// stats issues one read-only diagnostic against every server.
	stats(ctx context.Context, arg string) ([]serverStats, error)
	// flushAll empties every server.
	flushAll(ctx context.Context) error
	// ping verifies that every server answers.
	ping(ctx context.Context) error

	// servers lists the addresses this transport talks to.
	servers() []string
	// openConnections reports how many connections it holds, counted where it
	// dials rather than guessed from a pool size.
	openConnections() int
	// operationDials reports how many connections it has opened altogether,
	// counted at the same seam, or minus one where the connections belong to a
	// client this driver borrowed and never dialled.
	operationDials() int
	// close releases the connections this transport owns, and nothing it
	// borrowed.
	close() error
}

// helper issues the two commands a protocol may not be able to express itself.
//
// It exists because one option of one portable write cannot be honoured
// otherwise. [iqkvs.WriteOptions.PreserveTTL] asks a Replace to keep the item's
// existing expiry, and every memcached storage command carries an exptime that
// replaces it, so the only way to keep one is to read it first. Only the meta
// protocol can read it, so the variants that cannot ask through a small ASCII
// connection of their own, and the documentation says so rather than leaving a
// reader to discover a second kind of connection in a packet capture.
//
// The classic text client is the implementation, for every variant that needs
// one. The meta client is its own, because the commands are its own language.
type helper interface {
	// remaining reads an item's remaining expiry and the token that went with
	// it.
	remaining(ctx context.Context, key string) (ttl time.Duration, persistent bool, cas uint64, found bool, err error)
	// stats issues one read-only diagnostic against every server.
	stats(ctx context.Context, arg string) ([]serverStats, error)
	// metaSupported reports whether the server speaks the meta protocol, which
	// is asked by putting a meta get to a key that is not there.
	metaSupported(ctx context.Context) (bool, error)
	// close releases whatever the helper holds.
	close() error
}

// errNoServers reports a transport built with no servers, which is a defect in
// this driver rather than a configuration a caller can reach: validation
// refuses an empty address list before anything is built.
var errNoServers = errors.New("memcached: the transport has no servers")

// poolSet is the connection pools of one transport, one per server, with the
// rule that decides which of them a key belongs to.
type poolSet struct {
	where placement
	pools []*pool
}

// newPoolSet builds one pool per server, placing keys by the given rule.
//
// The rule is a parameter rather than a constant because a connection this
// driver opens beside somebody else's client has to place a key where that
// client would, and the two clients do not agree.
func newPoolSet(cfg Config, d dialer, where placement) *poolSet {
	set := &poolSet{where: where}
	set.pools = make([]*pool, len(cfg.Addrs))
	for i, address := range cfg.Addrs {
		set.pools[i] = newPool(address, d, cfg.MaxIdleConns)
	}
	return set
}

// pick returns the pool for a key.
func (s *poolSet) pick(key string) (*pool, error) {
	if len(s.pools) == 0 {
		return nil, errNoServers
	}
	return s.pools[s.where.pick(key)], nil
}

// group splits keys by the server that owns them, preserving the caller's
// order within each group so that a pipelined batch's replies can be matched by
// position where a protocol does not echo the key.
func (s *poolSet) group(keys []string) (map[int][]string, error) {
	if len(s.pools) == 0 {
		return nil, errNoServers
	}
	if len(s.pools) == 1 {
		return map[int][]string{0: keys}, nil
	}
	grouped := make(map[int][]string, len(s.pools))
	for _, key := range keys {
		index := s.where.pick(key)
		grouped[index] = append(grouped[index], key)
	}
	return grouped, nil
}

// addresses lists the servers in the order they were configured.
func (s *poolSet) addresses() []string {
	out := make([]string, len(s.pools))
	for i, p := range s.pools {
		out[i] = p.address
	}
	return out
}

// openConnections sums the connections every pool holds.
func (s *poolSet) openConnections() int {
	total := 0
	for _, p := range s.pools {
		total += p.openConnections()
	}
	return total
}

// dials sums the connections every pool has opened altogether.
func (s *poolSet) dials() int {
	total := 0
	for _, p := range s.pools {
		total += p.dials()
	}
	return total
}

// close releases every pool.
func (s *poolSet) close() error {
	var err error
	for _, p := range s.pools {
		err = errors.Join(err, p.close())
	}
	return err
}
