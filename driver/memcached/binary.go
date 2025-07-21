package memcached

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"github.com/iqhive/iqkvs"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// binaryClient is the binary protocol, written here.
//
// It is criterion 35's third variant and it is deprecated upstream.
// Upstream deprecation is why this variant is labelled legacy; it does not
// imply that every server has removed binary-protocol support.
//
// Framing is the easy half. Every request and every reply begins with a
// twenty-four byte header carrying the opcode, the lengths, an opaque word and
// the compare-and-swap token, so there is no line to parse and no end-of-stream
// condition to get wrong. What it cannot do is ask whether a key exists without
// fetching it or read a remaining expiry: the protocol has no command for
// either, and that is why the store it produces advertises less than the meta
// one.
type binaryClient struct {
	pools   *poolSet
	timeout time.Duration
	limit   atomic.Int64
}

// newBinaryClient builds the binary client.
func newBinaryClient(cfg Config, d dialer) *binaryClient {
	b := &binaryClient{pools: newPoolSet(cfg, d, newKetamaRing(cfg.Addrs)), timeout: cfg.Timeout}
	b.limit.Store(cfg.MaxValueBytes)
	return b
}

// The binary protocol's header, opcodes and statuses.
const (
	binaryHeaderBytes  = 24
	binaryRequestMagic = 0x80
	binaryReplyMagic   = 0x81

	binaryOpGet       = 0x00
	binaryOpSet       = 0x01
	binaryOpAdd       = 0x02
	binaryOpReplace   = 0x03
	binaryOpDelete    = 0x04
	binaryOpIncrement = 0x05
	binaryOpDecrement = 0x06
	binaryOpFlush     = 0x08
	binaryOpNoOp      = 0x0a
	binaryOpVersion   = 0x0b
	binaryOpGetKQ     = 0x0d
	binaryOpStat      = 0x10
	binaryOpTouch     = 0x1c
	binaryOpGAT       = 0x1d

	binaryStatusOK           = 0x0000
	binaryStatusKeyNotFound  = 0x0001
	binaryStatusKeyExists    = 0x0002
	binaryStatusValueTooLong = 0x0003
	binaryStatusInvalid      = 0x0004
	binaryStatusNotStored    = 0x0005
	binaryStatusNotNumeric   = 0x0006
	binaryStatusUnknown      = 0x0081
	binaryStatusOutOfMemory  = 0x0082
)

// binaryNoCreate is the expiration that tells an arithmetic command to refuse a
// key that is not there rather than to create it.
//
// All one bits, which is the protocol's own spelling and is why this driver
// cannot simply pass a zero: zero is a legal expiration meaning "never", so a
// client that used it to mean "do not create" would create every counter it
// meant to refuse.
const binaryNoCreate uint32 = 0xffffffff

// protocol names this implementation.
func (b *binaryClient) protocol() Protocol { return ProtocolBinary }

// features says what the binary protocol can express.
//
// It has the compare-and-swap token in its header, on the way in and on the way
// out, so both halves of the portable compare-and-swap are native. Its
// arithmetic carries an initial value and an expiration, so a counter can be
// created in one command. It has no command that reads an expiry and none that
// asks about a key without fetching it, and it cannot issue the section 4
// diagnostics in a form this driver reads, so the helper does those.
func (b *binaryClient) features() protocolFeatures {
	return protocolFeatures{casWrite: true, casDelete: true, counterCreate: true, stats: true}
}

// servers lists the addresses this client talks to.
func (b *binaryClient) servers() []string { return b.pools.addresses() }

// openConnections reports how many connections this client holds.
func (b *binaryClient) openConnections() int { return b.pools.openConnections() }

// operationDials reports how many connections this client has opened.
func (b *binaryClient) operationDials() int { return b.pools.dials() }

// close releases every pool.
func (b *binaryClient) close() error { return b.pools.close() }

// setValueLimit tells the parser how large a body the server may send.
func (b *binaryClient) setValueLimit(n int64) { b.limit.Store(n) }

// valueLimit is the bound the parser applies to a declared body length.
func (b *binaryClient) valueLimit() int { return int(b.limit.Load()) }

// withKey runs an exchange against the server that owns a key.
func (b *binaryClient) withKey(ctx context.Context, key string, fn func(c *conn) error) error {
	p, err := b.pools.pick(key)
	if err != nil {
		return err
	}
	return b.withPool(ctx, p, fn)
}

// withPool runs an exchange against one server.
func (b *binaryClient) withPool(ctx context.Context, p *pool, fn func(c *conn) error) error {
	c, err := p.get(ctx)
	if err != nil {
		// There is no connection, so nothing was written. Saying so is what
		// lets a caller retry a write that certainly did not happen.
		return &wireError{err: err}
	}
	defer p.put(c)

	c.begin()
	restore := c.deadline(ctx, b.timeout)
	defer restore()

	if err := fn(c); err != nil {
		return c.fail(ctx, err)
	}
	return nil
}

// eachServer runs an exchange against every server.
func (b *binaryClient) eachServer(ctx context.Context, fn func(c *conn, p *pool) error) error {
	var first error
	for _, p := range b.pools.pools {
		err := b.withPool(ctx, p, func(c *conn) error { return fn(c, p) })
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}

// binaryRequest is one command, in the terms the header is written from.
type binaryRequest struct {
	opcode byte
	key    string
	extras []byte
	value  []byte
	cas    uint64
	opaque uint32
}

// binaryReply is one answer, with the body already split into its three parts.
type binaryReply struct {
	opcode byte
	status uint16
	key    string
	extras []byte
	value  []byte
	cas    uint64
	opaque uint32
}

// The widths the header's own fields have, which are what a request has to fit
// into before it is written.
const (
	maxBinaryKeyBytes    = 1<<16 - 1
	maxBinaryExtrasBytes = 1<<8 - 1
	maxBinaryBodyBytes   = 1<<32 - 1
)

// writeRequest puts one command on the connection.
//
// The three lengths are checked against the widths the header carries them in
// rather than narrowed and hoped for. A length that did not fit would be
// written truncated, and the server would then read the rest of this driver's
// request as the beginning of the next command, which is a desynchronised
// connection rather than a failed one. Nothing a caller can pass reaches these
// bounds, because the key and the value are validated against the published
// limits first; this is what makes that true rather than assumed.
func (b *binaryClient) writeRequest(c *conn, r binaryRequest) error {
	body := len(r.extras) + len(r.key) + len(r.value)
	switch {
	case len(r.key) > maxBinaryKeyBytes:
		return &ClientError{Text: "the key is longer than the binary protocol's header can express"}
	case len(r.extras) > maxBinaryExtrasBytes:
		return &ClientError{Text: "the command's extras are longer than the binary protocol's header can express"}
	case body > maxBinaryBodyBytes:
		return &ClientError{Text: "the request is longer than the binary protocol's header can express"}
	}

	var header [binaryHeaderBytes]byte
	header[0] = binaryRequestMagic
	header[1] = r.opcode
	binary.BigEndian.PutUint16(header[2:4], uint16(min(len(r.key), maxBinaryKeyBytes)))
	header[4] = byte(min(len(r.extras), maxBinaryExtrasBytes))
	binary.BigEndian.PutUint32(header[8:12], uint32(min(body, maxBinaryBodyBytes)))
	binary.BigEndian.PutUint32(header[12:16], r.opaque)
	binary.BigEndian.PutUint64(header[16:24], r.cas)

	if _, err := c.rw.Write(header[:]); err != nil {
		return err
	}
	if _, err := c.rw.Write(r.extras); err != nil {
		return err
	}
	if _, err := c.rw.WriteString(r.key); err != nil {
		return err
	}
	_, err := c.rw.Write(r.value)
	return err
}

// readReply reads one answer.
//
// The body's length is a thirty-two bit number the server chooses, so it is
// checked against this store's item size limit before anything is allocated,
// and the value is then read in pieces so that what is allocated follows the
// bytes that arrive. Both are the bounded-allocation rule the driver contract asks for
// by name, and a header announcing four gibibytes costs a refusal rather than
// four gibibytes.
func (b *binaryClient) readReply(r *bufio.Reader) (binaryReply, error) {
	var header [binaryHeaderBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return binaryReply{}, err
	}
	if header[0] != binaryReplyMagic {
		return binaryReply{}, protocolErr(ProtocolBinary, "a reply beginning with the reply magic byte")
	}

	var (
		keyLen    = int(binary.BigEndian.Uint16(header[2:4]))
		extrasLen = int(header[4])
		status    = binary.BigEndian.Uint16(header[6:8])
		bodyLen   = int64(binary.BigEndian.Uint32(header[8:12]))
	)
	valueLen := bodyLen - int64(keyLen) - int64(extrasLen)
	if valueLen < 0 {
		return binaryReply{}, protocolErr(ProtocolBinary, "a header whose body is at least as long as its key and extras")
	}
	if keyLen > MaxKeyBytes {
		// The header carries the key length in sixteen bits and the protocol
		// accepts no key longer than [MaxKeyBytes], so a reply announcing one
		// is not a reply to anything this driver sent. It is refused before the
		// key is allocated rather than after it, because the allocation is the
		// damage: sixty-four kibibytes out of a twenty-four byte header is
		// exactly the arithmetic the bounded-allocation rule of the driver contract
		// exists to stop, and it is the one place in this parser where a
		// declared length rather than an arriving byte decided the size of a
		// buffer.
		return binaryReply{}, protocolErr(ProtocolBinary, "a key no longer than this protocol accepts")
	}
	if limit := int64(b.valueLimit()); limit > 0 && valueLen > limit {
		return binaryReply{}, protocolErr(ProtocolBinary, "a value no longer than this store's item size limit")
	}

	reply := binaryReply{
		opcode: header[1],
		status: status,
		cas:    binary.BigEndian.Uint64(header[16:24]),
		opaque: binary.BigEndian.Uint32(header[12:16]),
	}
	if extrasLen > 0 {
		reply.extras = make([]byte, extrasLen)
		if _, err := io.ReadFull(r, reply.extras); err != nil {
			return binaryReply{}, err
		}
	}
	if keyLen > 0 {
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(r, key); err != nil {
			return binaryReply{}, err
		}
		reply.key = string(key)
	}
	if valueLen > 0 {
		value, err := readCounted(r, int(valueLen))
		if err != nil {
			return binaryReply{}, err
		}
		reply.value = value
	}
	return reply, nil
}

// readCounted reads a known number of bytes, growing the buffer as they
// arrive rather than allocating the whole of a length somebody else declared.
func readCounted(r *bufio.Reader, size int) ([]byte, error) {
	var body []byte
	for len(body) < size {
		want := min(size-len(body), readBodyChunk)
		start := len(body)
		body = slices.Grow(body, want)[:start+want]
		if _, err := io.ReadFull(r, body[start:]); err != nil {
			return nil, err
		}
	}
	return body, nil
}

// roundTrip sends one command and reads its answer.
func (b *binaryClient) roundTrip(c *conn, r binaryRequest) (binaryReply, error) {
	if err := b.writeRequest(c, r); err != nil {
		return binaryReply{}, err
	}
	if err := c.flush(); err != nil {
		return binaryReply{}, err
	}
	return b.readReply(c.rw.Reader)
}

// statusError turns a status this driver did not expect into an error.
//
// The statuses that are answers rather than failures, a key that was not there
// and a condition that did not hold, are handled by the caller, because whether
// they are failures depends on what was asked.
func (b *binaryClient) statusError(status uint16) error {
	switch status {
	case binaryStatusOK:
		return nil
	case binaryStatusValueTooLong:
		return &ClientError{Text: "object too large for cache"}
	case binaryStatusInvalid:
		return &ClientError{Text: "invalid arguments"}
	case binaryStatusNotNumeric:
		return &ClientError{Text: "cannot increment or decrement non-numeric value"}
	case binaryStatusOutOfMemory:
		return &ServerError{Text: "out of memory storing object"}
	case binaryStatusUnknown:
		// The binary protocol's own spelling of a command the server does not
		// have, which is the same fact the text protocols send as a bare ERROR
		// and reaches a caller as the same unsupported sentinel.
		return &UnknownCommandError{Protocol: ProtocolBinary}
	default:
		return protocolErr(ProtocolBinary, "a status this driver knows")
	}
}

// get reads one key. The compare-and-swap token is in every reply's header, so
// asking for it costs nothing and the flag is ignored.
func (b *binaryClient) get(ctx context.Context, key string, _ bool) (item, bool, error) {
	var (
		out   item
		found bool
	)
	err := b.withKey(ctx, key, func(c *conn) error {
		reply, err := b.roundTrip(c, binaryRequest{opcode: binaryOpGet, key: key})
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			out = item{key: key, value: reply.value, flags: binaryFlags(reply.extras), cas: reply.cas}
			found = true
			return nil
		case binaryStatusKeyNotFound:
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// binaryFlags reads the client flags a get reply carries in its extras.
func binaryFlags(extras []byte) uint32 {
	if len(extras) < 4 {
		return 0
	}
	return binary.BigEndian.Uint32(extras[:4])
}

// getMany reads several keys, pipelining a quiet get per key and ending the
// batch with a no-op.
//
// The quiet get says nothing about a miss, so a batch of misses costs one reply
// rather than one per key, and the no-op is what tells this client that every
// earlier command has been answered. It is the same shape the meta protocol
// uses, and the reason both need it is the same: a pipelined batch has no other
// end.
func (b *binaryClient) getMany(ctx context.Context, keys []string, fn func(item)) error {
	grouped, err := b.pools.group(keys)
	if err != nil {
		return err
	}
	for index, group := range grouped {
		if len(group) == 0 {
			continue
		}
		err := b.withPool(ctx, b.pools.pools[index], func(c *conn) error {
			for i, key := range group {
				req := binaryRequest{opcode: binaryOpGetKQ, key: key, opaque: uint32(i)}
				if err := b.writeRequest(c, req); err != nil {
					return err
				}
			}
			if err := b.writeRequest(c, binaryRequest{opcode: binaryOpNoOp}); err != nil {
				return err
			}
			if err := c.flush(); err != nil {
				return err
			}
			for {
				reply, err := b.readReply(c.rw.Reader)
				if err != nil {
					return err
				}
				if reply.opcode == binaryOpNoOp {
					return nil
				}
				switch reply.status {
				case binaryStatusOK:
					if int(reply.opaque) >= len(group) {
						return protocolErr(ProtocolBinary, "a reply whose opaque word names one of the keys this batch asked for")
					}
					fn(item{
						key:   group[reply.opaque],
						value: reply.value,
						flags: binaryFlags(reply.extras),
						cas:   reply.cas,
					})
				case binaryStatusKeyNotFound:
					// A quiet get should not answer a miss at all, and a
					// server that does is still telling the truth.
				default:
					return b.statusError(reply.status)
				}
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// write performs one storage command.
func (b *binaryClient) write(ctx context.Context, r writeRequest) (writeOutcome, error) {
	var out writeOutcome
	err := b.withKey(ctx, r.key, func(c *conn) error {
		req := binaryRequest{opcode: binaryOpcode(r.mode), key: r.key, value: r.value}
		if r.useCAS {
			req.cas = r.cas
		}
		var extras [8]byte
		binary.BigEndian.PutUint32(extras[0:4], r.flags)
		binary.BigEndian.PutUint32(extras[4:8], expiry32(r.expiry))
		req.extras = extras[:]
		reply, err := b.roundTrip(c, req)
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			out = writeOutcome{result: writeStored, cas: reply.cas}
			return nil
		case binaryStatusNotStored:
			out = writeOutcome{result: writeNotStored}
			return nil
		case binaryStatusKeyExists:
			// The protocol uses one status for two answers: an add that found
			// the key, and a compare-and-swap whose token did not match. Which
			// it is follows from what was asked, and nothing else can tell
			// them apart.
			switch {
			case r.useCAS:
				out = writeOutcome{result: writeConflict}
			default:
				out = writeOutcome{result: writeNotStored}
			}
			return nil
		case binaryStatusKeyNotFound:
			out = writeOutcome{result: writeMissing}
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	if err != nil {
		return writeOutcome{}, err
	}
	return out, nil
}

// expiry32 narrows an exptime to the thirty-two bits the header carries.
//
// memcached's own expiry is a thirty-two bit number, whether it is a number of
// seconds from now or an absolute time, so a value that does not fit is a value
// no memcached can hold and is clamped rather than truncated: truncating an
// absolute time produces an expiry in the past, which deletes the item at once
// and says nothing about why.
func expiry32(expiry int64) uint32 {
	switch {
	case expiry <= 0:
		return 0
	case expiry > int64(binaryNoCreate-1):
		return binaryNoCreate - 1
	default:
		return uint32(expiry)
	}
}

// binaryOpcode is the command one storage mode becomes.
func binaryOpcode(mode writeMode) byte {
	switch mode {
	case modeAdd:
		return binaryOpAdd
	case modeReplace:
		return binaryOpReplace
	case modeSet:
		return binaryOpSet
	default:
		return binaryOpSet
	}
}

// remove deletes one key, conditioned on a token when the caller supplied one.
func (b *binaryClient) remove(ctx context.Context, key string, cas uint64, useCAS bool) (writeResult, error) {
	result := writeNotStored
	err := b.withKey(ctx, key, func(c *conn) error {
		req := binaryRequest{opcode: binaryOpDelete, key: key}
		if useCAS {
			req.cas = cas
		}
		reply, err := b.roundTrip(c, req)
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			result = writeStored
			return nil
		case binaryStatusKeyNotFound:
			result = writeMissing
			return nil
		case binaryStatusKeyExists:
			result = writeConflict
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	if err != nil {
		return writeNotStored, err
	}
	return result, nil
}

// touch sets an item's expiry without transferring it.
func (b *binaryClient) touch(ctx context.Context, key string, expiry int64) (bool, error) {
	found := false
	err := b.withKey(ctx, key, func(c *conn) error {
		var extras [4]byte
		binary.BigEndian.PutUint32(extras[:], expiry32(expiry))
		reply, err := b.roundTrip(c, binaryRequest{opcode: binaryOpTouch, key: key, extras: extras[:]})
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			found = true
			return nil
		case binaryStatusKeyNotFound:
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	return found, err
}

// getAndTouch reads an item and sets its expiry in one command.
func (b *binaryClient) getAndTouch(ctx context.Context, key string, expiry int64) (item, bool, error) {
	var (
		out   item
		found bool
	)
	err := b.withKey(ctx, key, func(c *conn) error {
		var extras [4]byte
		binary.BigEndian.PutUint32(extras[:], expiry32(expiry))
		reply, err := b.roundTrip(c, binaryRequest{opcode: binaryOpGAT, key: key, extras: extras[:]})
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			out = item{key: key, value: reply.value, flags: binaryFlags(reply.extras), cas: reply.cas}
			found = true
			return nil
		case binaryStatusKeyNotFound:
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// counter performs one arithmetic command.
//
// The extras carry the delta, the value to seed a key that is not there with,
// and the expiry to give it. The seeded value is the initial value alone: the
// delta is not applied to a key the command created, which is the same rule the
// meta protocol has and is why the store passes the delta as the initial value
// for a counter starting at zero.
func (b *binaryClient) counter(ctx context.Context, r counterRequest) (uint64, bool, error) {
	var (
		value uint64
		found bool
	)
	err := b.withKey(ctx, r.key, func(c *conn) error {
		var extras [20]byte
		binary.BigEndian.PutUint64(extras[0:8], r.delta)
		binary.BigEndian.PutUint64(extras[8:16], r.initial)
		switch {
		case r.create:
			binary.BigEndian.PutUint32(extras[16:20], expiry32(r.expiry))
		default:
			binary.BigEndian.PutUint32(extras[16:20], binaryNoCreate)
		}
		opcode := byte(binaryOpIncrement)
		if r.down {
			opcode = binaryOpDecrement
		}
		reply, err := b.roundTrip(c, binaryRequest{opcode: opcode, key: r.key, extras: extras[:]})
		if err != nil {
			return err
		}
		switch reply.status {
		case binaryStatusOK:
			if len(reply.value) < 8 {
				return protocolErr(ProtocolBinary, "an arithmetic reply carrying a sixty-four bit value")
			}
			value, found = binary.BigEndian.Uint64(reply.value[:8]), true
			return nil
		case binaryStatusKeyNotFound, binaryStatusNotStored:
			return nil
		case binaryStatusKeyExists:
			return nil
		default:
			return b.statusError(reply.status)
		}
	})
	return value, found, err
}

// exists is not something the binary protocol can answer: it has no command
// that reports a key without transferring it.
func (b *binaryClient) exists(context.Context, string) (bool, error) {
	return false, errUnsupportedByProtocol(ProtocolBinary, "ask whether a key is there without fetching it")
}

// remaining is not something the binary protocol can answer: it has no command
// that returns an expiry.
func (b *binaryClient) remaining(context.Context, string) (time.Duration, bool, uint64, bool, error) {
	return 0, false, 0, false, errUnsupportedByProtocol(ProtocolBinary, "read an item's remaining expiry")
}

// stats issues one read-only diagnostic against every server.
//
// The reply is a stream of one pair per line, ended by a reply carrying no key
// at all, which is the binary protocol's version of the text protocol's END.
func (b *binaryClient) stats(ctx context.Context, arg string) ([]serverStats, error) {
	out := make([]serverStats, 0, len(b.pools.pools))
	err := b.eachServer(ctx, func(c *conn, p *pool) error {
		if err := b.writeRequest(c, binaryRequest{opcode: binaryOpStat, key: arg}); err != nil {
			return err
		}
		if err := c.flush(); err != nil {
			return err
		}
		fields := map[string]string{}
		for range maxStatLines {
			reply, err := b.readReply(c.rw.Reader)
			if err != nil {
				return err
			}
			if err := b.statusError(reply.status); err != nil {
				return err
			}
			if reply.key == "" {
				out = append(out, serverStats{address: p.address, fields: fields})
				return nil
			}
			fields[reply.key] = string(reply.value)
		}
		return protocolErr(ProtocolBinary, "a stats reply that ends")
	})
	return out, err
}

// flushAll empties every server.
func (b *binaryClient) flushAll(ctx context.Context) error {
	return b.eachServer(ctx, func(c *conn, _ *pool) error {
		reply, err := b.roundTrip(c, binaryRequest{opcode: binaryOpFlush})
		if err != nil {
			return err
		}
		return b.statusError(reply.status)
	})
}

// ping verifies that every server answers.
func (b *binaryClient) ping(ctx context.Context) error {
	return b.eachServer(ctx, func(c *conn, _ *pool) error {
		reply, err := b.roundTrip(c, binaryRequest{opcode: binaryOpVersion})
		if err != nil {
			return err
		}
		return b.statusError(reply.status)
	})
}

// dialer opens one connection to one server, with the configuration's
// transport security and its bound.
//
// It is a value rather than a function so that a test can replace the network
// underneath the three protocol implementations without replacing the pooling,
// the deadlines or the framing, which is where their defects would be.
type dialer struct {
	// dial opens the raw connection. A test replaces it; nothing else does.
	dial func(ctx context.Context, address string) (net.Conn, error)
	// timeout bounds establishing one connection when the caller's context
	// carries no earlier deadline.
	timeout time.Duration
}

// newDialer builds the dialler a configuration describes.
//
// Everything that can fail about transport security fails here, before a
// connection is attempted, which is what keeps a certificate that cannot be
// read from arriving as a handshake failure on somebody's first write.
func newDialer(cfg Config) (dialer, error) {
	tlsConfig, err := cfg.TLS.ClientConfig(driverName)
	if err != nil {
		return dialer{}, err
	}
	netDialer := &net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: cfg.KeepAlive}
	return dialer{
		timeout: cfg.DialTimeout,
		dial: func(ctx context.Context, address string) (net.Conn, error) {
			if tlsConfig == nil {
				return netDialer.DialContext(ctx, "tcp", address)
			}
			return (&tls.Dialer{NetDialer: netDialer, Config: tlsConfig}).DialContext(ctx, "tcp", address)
		},
	}, nil
}

// conn is one connection to one server, with the buffered reader and writer the
// protocols frame their commands through.
type conn struct {
	nc   net.Conn
	rw   *bufio.ReadWriter
	pool *pool
	// sent records whether this exchange has reached the socket, which is the
	// whole of the ambiguity model: a write that was never put on the wire
	// certainly did not happen and may be retried freely, and one that was may
	// have been applied by a server that then stopped answering.
	sent bool
	// broken marks a connection whose framing this driver has lost track of,
	// so that it is closed rather than returned to the free list. A connection
	// with an unread reply on it hands that reply to whoever takes it next,
	// which is how one caller comes to read another caller's value.
	broken bool
}

// bufferSize is how much of a reply one connection buffers.
//
// It is a page, which holds a whole reply line and the beginning of a body for
// every command this driver issues, so an ordinary get costs one read from the
// socket rather than two.
const bufferSize = 4096

// pool holds the connections to one server.
//
// One pool per server, because memcached servers do not know about each other:
// a connection to one is of no use to a request the selector routed to another,
// and a single shared pool would hand a command to whichever server answered
// last.
type pool struct {
	address string
	dialer  dialer
	maxIdle int

	mu     sync.Mutex
	free   []*conn
	closed bool

	// open counts the connections this pool has dialled and not yet closed,
	// which is what section 10 asks a remote driver to report and what
	// the driver report item 3's leak check counts on either side of a Close.
	open atomic.Int64
	// dialled counts every connection this pool has opened, whether or not it
	// still holds it.
	//
	// It is a total where open is a level, and the two answer different
	// questions. A pool that closed a connection and opened another holds as
	// many as it did and has dialled one more, so a caller watching for a pool
	// that opens a socket for the work rather than for its callers reads this
	// and cannot read that. It is never decremented, because an event that
	// happened does not stop having happened when its connection closes.
	dialled atomic.Int64
}

// newPool builds the pool for one server.
func newPool(address string, d dialer, maxIdle int) *pool {
	if maxIdle < 1 {
		maxIdle = 1
	}
	return &pool{address: address, dialer: d, maxIdle: maxIdle}
}

// get returns a connection, taking an idle one where there is one and dialling
// otherwise.
func (p *pool) get(ctx context.Context) (*conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, iqkvs.ErrClosed
	}
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()

	ctx, cancel := p.dialContext(ctx)
	defer cancel()
	nc, err := p.dialer.dial(ctx, p.address)
	if err != nil {
		return nil, err
	}
	p.open.Add(1)
	p.dialled.Add(1)
	c := &conn{
		nc:   nc,
		rw:   bufio.NewReadWriter(bufio.NewReaderSize(nc, bufferSize), bufio.NewWriterSize(nc, bufferSize)),
		pool: p,
	}
	// A pool closed while this dial was in flight must not keep the
	// connection, or a Close that returned would leave a socket open behind
	// it.
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		c.discard()
		return nil, iqkvs.ErrClosed
	}
	p.mu.Unlock()
	return c, nil
}

// dialContext bounds one dial.
func (p *pool) dialContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.dialer.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.dialer.timeout)
}

// put returns a connection to the free list, or closes it when the pool is full
// or the connection is no longer trustworthy.
func (p *pool) put(c *conn) {
	if c == nil {
		return
	}
	if c.broken {
		c.discard()
		return
	}
	p.mu.Lock()
	if p.closed || len(p.free) >= p.maxIdle {
		p.mu.Unlock()
		c.discard()
		return
	}
	p.free = append(p.free, c)
	p.mu.Unlock()
}

// close releases every idle connection and refuses further use.
//
// A connection in flight is not closed here: the caller that holds it will
// return it, find the pool closed and discard it, so a Close concurrent with an
// operation does not pull the socket out from under a read in progress.
func (p *pool) close() error {
	p.mu.Lock()
	p.closed = true
	free := p.free
	p.free = nil
	p.mu.Unlock()

	var err error
	for _, c := range free {
		err = errors.Join(err, c.closeConn())
	}
	return err
}

// openConnections reports how many connections this pool holds.
func (p *pool) openConnections() int { return int(p.open.Load()) }

// dials reports how many connections this pool has opened altogether.
func (p *pool) dials() int { return int(p.dialled.Load()) }

// discard closes a connection without reporting the failure, for the paths
// where the connection is already being thrown away.
func (c *conn) discard() { _ = c.closeConn() }

// closeConn closes the socket and decrements the pool's count once.
func (c *conn) closeConn() error {
	if c.pool != nil {
		c.pool.open.Add(-1)
		c.pool = nil
		return c.nc.Close()
	}
	return nil
}

// deadline puts the caller's bound on the socket and returns the function that
// takes it off again.
//
// Two things bound a request and they are not the same. The context is the
// caller's, and a context cancelled while a reply is being waited for has to
// interrupt the read rather than be noticed after it, which is what the
// [context.AfterFunc] does: setting the deadline to now makes the read in
// progress fail at once. The configured timeout is this driver's, and applies
// when the caller set no deadline of their own, so that a server that accepts a
// connection and never answers does not hold a goroutine for ever.
func (c *conn) deadline(ctx context.Context, timeout time.Duration) func() {
	when, ok := ctx.Deadline()
	if !ok || (timeout > 0 && time.Now().Add(timeout).Before(when)) {
		if timeout > 0 {
			when, ok = time.Now().Add(timeout), true
		}
	}
	if ok {
		_ = c.nc.SetDeadline(when)
	}
	stop := context.AfterFunc(ctx, func() { _ = c.nc.SetDeadline(time.Now()) })
	return func() {
		if !stop() {
			// The context finished and the watcher has run, or is running, and
			// what it does is move this connection's deadline. A connection
			// whose deadline somebody else is still changing is not one to
			// hand to the next caller, whose read would then fail for a reason
			// belonging to an operation that has already returned.
			c.broken = true
			return
		}
		// The bound belonged to one exchange. Clearing it means a connection
		// that sat in the pool past its deadline is not one whose next read
		// fails before it starts.
		_ = c.nc.SetDeadline(time.Time{})
	}
}

// flush puts what has been written on to the socket and records that the whole
// command is there.
//
// Every command goes out through this rather than through the writer directly,
// because the moment the last of the bytes leaves is the moment a failure stops
// being certainly harmless and starts being ambiguous, and a driver that
// guessed would either retry a write that happened or refuse to retry one that
// did not.
//
// A flush that failed leaves this false, and that is a claim about the command
// rather than about the bytes: every command this driver sends ends with the
// flush that carries its last byte, so a flush that did not complete left the
// server holding a command it cannot act on, waiting for the rest of it. A
// flush that succeeded is the other case, and it is still only a claim about
// this end of the connection: the bytes are in the kernel's hands, the server
// may never see them, and that is exactly the uncertainty the ambiguous
// classification exists to report.
func (c *conn) flush() error {
	if err := c.rw.Flush(); err != nil {
		return err
	}
	c.sent = true
	return nil
}

// begin marks the start of one exchange, before anything is written.
func (c *conn) begin() { c.sent = false }

// fail records that the connection can no longer be reused and returns the
// error the caller should report.
//
// A cancelled or expired context is reported as the context's own error rather
// than as the timeout the socket produced, because a caller that gave up is not
// the same event as a server that did not answer, and only one of them says
// anything about the backend.
//
// The answer carries whether the request reached the socket, so that the store
// above classifies the failure from what happened rather than from the safe
// assumption it would otherwise have to make.
func (c *conn) fail(ctx context.Context, err error) error {
	c.broken = true
	if ctxErr := ctx.Err(); ctxErr != nil {
		return &wireError{sent: c.sent, err: ctxErr}
	}
	return &wireError{sent: c.sent, err: err}
}
