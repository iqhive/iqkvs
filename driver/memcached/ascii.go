package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
)

// The failures a reply can have that are about its shape rather than its
// content.
var (
	// errLineTooLong reports a reply line longer than one connection buffer.
	//
	// It is a bound rather than a limitation. A reply line is bytes an
	// attacker can influence, and a reader that grew a buffer until the line
	// ended would let whoever writes the values decide how much memory this
	// process uses.
	errLineTooLong = errors.New("memcached: the reply line is longer than this driver will read")
	// errBodyTooLong reports a reply announcing a body larger than this store
	// will accept.
	//
	// The check is made before anything is allocated, which is the whole point
	// of it: a reply that announces four gibibytes must not cost four
	// gibibytes to refuse.
	errBodyTooLong = errors.New("memcached: the reply announces a body larger than this store's item size limit")
)

// readLine returns the next reply line without its terminator.
//
// The slice points into the connection's own buffer and is valid until the
// next read from it, which is what makes an ordinary reply cost no allocation
// at all. A caller keeping any part of it copies it.
func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, errLineTooLong
		}
		return nil, err
	}
	// The protocol ends every line with a carriage return and a line feed, and
	// servers in the wild have been known to send only the second. Trimming
	// whichever arrived is what keeps a reply readable either way.
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

// readBodyChunk is how much of a body is allocated at a time.
//
// The reason for reading a body in pieces rather than in one allocation is the
// bounded-allocation rule the driver contract asks for by name: what this driver
// allocates follows the bytes that have arrived rather than the length the
// reply declared. A reply that announces a large body and then ends costs the
// chunk that was being filled and nothing more.
const readBodyChunk = 32 * 1024

// readBody reads a declared number of bytes, then the terminator that follows
// them.
//
// The declared length is checked against the limit before anything is
// allocated, and the buffer then grows as the bytes arrive. Both bounds are
// deliberate and neither replaces the other: the first refuses a reply this
// store could not have written, and the second means that even a permitted
// length costs only what turns up.
func readBody(r *bufio.Reader, size, limit int) ([]byte, error) {
	if size < 0 {
		return nil, errBodyTooLong
	}
	if limit > 0 && size > limit {
		return nil, errBodyTooLong
	}

	var body []byte
	for len(body) < size {
		want := min(size-len(body), readBodyChunk)
		start := len(body)
		body = slices.Grow(body, want)[:start+want]
		if _, err := io.ReadFull(r, body[start:]); err != nil {
			return nil, err
		}
	}

	// The body is followed by the same terminator every line has, and a server
	// that sent a different number of bytes from the one it announced is a
	// server this connection can no longer be framed against.
	var trailer [2]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return nil, err
	}
	if trailer[0] != '\r' || trailer[1] != '\n' {
		return nil, errBodyMisframed
	}
	return body, nil
}

// errBodyMisframed reports a body not followed by the terminator the reply
// announced it would be.
var errBodyMisframed = errors.New("memcached: the reply body is not followed by its terminator")

// parseUint reads a non-negative decimal number from a reply token.
//
// It is here rather than strconv because a reply token is a byte slice into the
// connection's buffer, and strconv.ParseUint takes a string, which would
// allocate one per token on every read this driver performs.
func parseUint(b []byte) (uint64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		digit := uint64(c - '0')
		// The check is before the multiplication rather than after it, because
		// after it the answer has already wrapped and a wrapped length is a
		// length that passes every bound below it.
		if n > (1<<64-1-digit)/10 {
			return 0, false
		}
		n = n*10 + digit
	}
	return n, true
}

// parseSize reads a body length, refusing anything that will not fit in an int.
//
// This repository is sixty-four-bit only, so an int holds any length a
// memcached reply can carry; the check is here because a parser that trusted
// the number would turn a malformed reply into a negative length, and a
// negative length is how a bound stops being one.
func parseSize(b []byte) (int, bool) {
	n, ok := parseUint(b)
	if !ok || n > uint64(maxRepresentableValueBytes) {
		return 0, false
	}
	return int(n), true
}

// nextToken splits a reply line at the first space, returning the token and
// what is left.
//
// It exists so that a reply is read without allocating: strings.Fields over a
// line would allocate a slice and a string per token on every get.
func nextToken(line []byte) (token, rest []byte) {
	for i, c := range line {
		if c == ' ' {
			return line[:i], line[i+1:]
		}
	}
	return line, nil
}

// The reply tokens of the text protocols, as constants rather than as a table
// of byte slices, because the restriction on mutable package state forbids package-level state and a byte
// slice is mutable however it is spelled.
const (
	replyEnd               = "END"
	replyStored            = "STORED"
	replyNotStored         = "NOT_STORED"
	replyExists            = "EXISTS"
	replyNotFound          = "NOT_FOUND"
	replyDeleted           = "DELETED"
	replyTouched           = "TOUCHED"
	replyOK                = "OK"
	replyError             = "ERROR"
	replyValuePrefix       = "VALUE "
	replyStatPrefix        = "STAT "
	replyVersionPrefix     = "VERSION"
	replyServerErrorPrefix = "SERVER_ERROR "
	replyClientErrorPrefix = "CLIENT_ERROR "

	// The meta protocol's own codes. They are two letters and a space rather
	// than words, which is most of why the meta protocol is smaller on the
	// wire than the one it replaces.
	replyMetaHit       = "HD"
	replyMetaValue     = "VA "
	replyMetaMiss      = "EN"
	replyMetaNotFound  = "NF"
	replyMetaNotStored = "NS"
	replyMetaConflict  = "EX"
	replyMetaNoOp      = "MN"
)

// lineIs reports whether a reply line is exactly a token.
//
// The conversion allocates nothing: comparing a string conversion of a byte
// slice against a constant is the one place the compiler is guaranteed not to
// copy, which is why the tokens are constants and the comparison is spelled
// this way.
func lineIs(line []byte, token string) bool { return string(line) == token }

// linePrefix reports whether a reply line begins with a token, without
// allocating for the same reason.
func linePrefix(line []byte, token string) bool {
	return len(line) >= len(token) && string(line[:len(token)]) == token
}

// asciiBase is what the two text protocols share.
//
// The classic protocol and the meta protocol are the same connection, the same
// framing of a line and a counted body, and the same three administrative
// commands. What differs is the vocabulary. Putting the common half here is
// what keeps the two clients to their differences, and it is also what lets the
// classic client stand in as the helper the binary variant and the adapter
// borrow.
type asciiBase struct {
	// label names the protocol in an error, so that a failure says which of
	// the four could not read the reply.
	label   Protocol
	pools   *poolSet
	timeout time.Duration
	// limit is the largest body this client will read, which the probe raises
	// or lowers to whatever the server reports. It is atomic because the probe
	// runs inside Open while nothing else is using the client, and because a
	// reader that took a lock per reply would pay for a setting that changes
	// once.
	limit atomic.Int64
}

// newASCIIBase builds the shared half of a text client, in place.
//
// In place rather than returned, because the base carries an atomic and an
// atomic must not be copied: a value returned by assignment would be a second
// copy of the bound the probe is about to set, and the client would read the
// one nobody wrote to.
func newASCIIBase(b *asciiBase, label Protocol, cfg Config, d dialer, where placement) {
	b.label = label
	b.pools = newPoolSet(cfg, d, where)
	b.timeout = cfg.Timeout
	b.limit.Store(cfg.MaxValueBytes)
}

// protocol names this implementation.
func (b *asciiBase) protocol() Protocol { return b.label }

// servers lists the addresses this client talks to.
func (b *asciiBase) servers() []string { return b.pools.addresses() }

// openConnections reports how many connections this client holds.
func (b *asciiBase) openConnections() int { return b.pools.openConnections() }

// operationDials reports how many connections this client has opened.
func (b *asciiBase) operationDials() int { return b.pools.dials() }

// close releases every pool.
func (b *asciiBase) close() error { return b.pools.close() }

// setValueLimit tells the parser how large a body the server may send.
func (b *asciiBase) setValueLimit(n int64) { b.limit.Store(n) }

// valueLimit is the bound the parser applies to a declared body length.
func (b *asciiBase) valueLimit() int { return int(b.limit.Load()) }

// withKey runs an exchange against the server that owns a key.
func (b *asciiBase) withKey(ctx context.Context, key string, fn func(c *conn) error) error {
	p, err := b.pools.pick(key)
	if err != nil {
		return err
	}
	return b.withPool(ctx, p, fn)
}

// withPool runs an exchange against one server, taking a connection and
// returning it unless the exchange lost track of the framing.
func (b *asciiBase) withPool(ctx context.Context, p *pool, fn func(c *conn) error) error {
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

// eachServer runs an exchange against every server, reporting the first
// failure and still visiting the rest.
//
// Every server, because memcached servers do not know about each other: a
// count, a flush and a liveness check are each about one server, and the
// store's answer is the several answers put together.
func (b *asciiBase) eachServer(ctx context.Context, fn func(c *conn, p *pool) error) error {
	var first error
	for _, p := range b.pools.pools {
		err := b.withPool(ctx, p, func(c *conn) error { return fn(c, p) })
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}

// stats issues one read-only diagnostic against every server.
//
// It is section 4's diagnostic for this backend: it reads the server's own
// configuration, changes nothing, and is the only way to learn the item size
// limit the operator started the server with.
func (b *asciiBase) stats(ctx context.Context, arg string) ([]serverStats, error) {
	out := make([]serverStats, 0, len(b.pools.pools))
	err := b.eachServer(ctx, func(c *conn, p *pool) error {
		command := "stats"
		if arg != "" {
			command += " " + arg
		}
		if _, err := c.rw.WriteString(command + "\r\n"); err != nil {
			return err
		}
		if err := c.flush(); err != nil {
			return err
		}
		fields, err := b.readStats(c.rw.Reader)
		if err != nil {
			return err
		}
		out = append(out, serverStats{address: p.address, fields: fields})
		return nil
	})
	return out, err
}

// maxStatLines bounds how many settings one server may report.
//
// A stats reply is a stream terminated by END, so its length is the server's
// decision, and a reader that grew a map until the stream ended would let a
// server decide how much memory this process uses. memcached reports a few
// dozen; this is far above that and far below anything that matters.
const maxStatLines = 4096

// readStats reads STAT lines until END.
func (b *asciiBase) readStats(r *bufio.Reader) (map[string]string, error) {
	fields := map[string]string{}
	for range maxStatLines {
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if lineIs(line, replyEnd) {
			return fields, nil
		}
		if !linePrefix(line, replyStatPrefix) {
			return nil, b.replyError(line, "a STAT line or END")
		}
		name, value := nextToken(line[len(replyStatPrefix):])
		if len(name) == 0 {
			return nil, protocolErr(b.label, "a STAT line naming a setting")
		}
		fields[string(name)] = string(value)
	}
	return nil, protocolErr(b.label, "a stats reply that ends")
}

// flushAll empties every server.
func (b *asciiBase) flushAll(ctx context.Context) error {
	return b.eachServer(ctx, func(c *conn, _ *pool) error {
		if _, err := c.rw.WriteString("flush_all\r\n"); err != nil {
			return err
		}
		if err := c.flush(); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		if !lineIs(line, replyOK) {
			return b.replyError(line, "OK")
		}
		return nil
	})
}

// ping verifies that every server answers.
//
// The version command, because it is the cheapest thing a memcached server
// will answer and because it touches no key: a liveness check that wrote or
// read a key would be a liveness check that could fail for a reason that has
// nothing to do with liveness.
func (b *asciiBase) ping(ctx context.Context) error {
	return b.eachServer(ctx, func(c *conn, _ *pool) error {
		if _, err := c.rw.WriteString("version\r\n"); err != nil {
			return err
		}
		if err := c.flush(); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		if !linePrefix(line, replyVersionPrefix) {
			return b.replyError(line, "VERSION")
		}
		return nil
	})
}

// metaSupported reports whether the server speaks the meta protocol.
//
// The question is put to a key that is not there, so that the answer is the
// server's opinion of the command rather than of the key: a server that has the
// command answers that the key is missing, and one that does not answers that
// the command is an error.
func (b *asciiBase) metaSupported(ctx context.Context) (bool, error) {
	// Every server has to have it, not the last one asked. A deployment part
	// way through an upgrade would otherwise open a meta store that works
	// against some of its servers and fails against the rest, which is worse
	// than refusing to open at all.
	supported, answered := true, false
	err := b.eachServer(ctx, func(c *conn, _ *pool) error {
		answered = true
		if err := writeCommand(c, "mg ", metaProbeKey, " t"); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case lineIs(line, replyMetaMiss), linePrefix(line, replyMetaHit):
			return nil
		case lineIs(line, replyError):
			supported = false
			return nil
		default:
			return b.replyError(line, "EN, HD or ERROR")
		}
	})
	return supported && answered, err
}

// metaProbeKey is the key the meta-support question is asked about.
//
// It is this driver's own name and is never written, so the answer is about the
// command rather than about anything a caller stored.
const metaProbeKey = "iqkvs-meta-protocol-probe"

// replyError turns an unexpected reply line into the right error.
//
// The server's own refusals are kept as themselves, because a SERVER_ERROR is
// a diagnosis and a CLIENT_ERROR is a defect in this driver, and both are more
// useful than "the reply did not parse". Anything else is a protocol failure,
// which also means the connection can no longer be framed.
func (b *asciiBase) replyError(line []byte, expected string) error {
	switch {
	case linePrefix(line, replyServerErrorPrefix):
		return &ServerError{Text: sanitiseServerText(string(line[len(replyServerErrorPrefix):]))}
	case linePrefix(line, replyClientErrorPrefix):
		return &ClientError{Text: sanitiseServerText(string(line[len(replyClientErrorPrefix):]))}
	case lineIs(line, replyError):
		// A bare ERROR is a command this server does not have rather than a
		// refusal of one it does, which is why it is not a ServerError: the
		// caller's branch for it is the unsupported one.
		return &UnknownCommandError{Protocol: b.label}
	default:
		return protocolErr(b.label, expected)
	}
}

// bodyError keeps the two bounded-allocation refusals as protocol failures.
func (b *asciiBase) bodyError(err error) error {
	if errors.Is(err, errBodyTooLong) || errors.Is(err, errBodyMisframed) {
		return protocolErr(b.label, "a body no longer than this store's item size limit")
	}
	return err
}

// writeCommand writes a one-line command made of a verb, a key and a tail.
func writeCommand(c *conn, verb, key, tail string) error {
	if _, err := c.rw.WriteString(verb); err != nil {
		return err
	}
	if _, err := c.rw.WriteString(key); err != nil {
		return err
	}
	if _, err := c.rw.WriteString(tail); err != nil {
		return err
	}
	if _, err := c.rw.WriteString("\r\n"); err != nil {
		return err
	}
	return c.flush()
}

// textClient is the classic text protocol, written here.
//
// It is criterion 35's second variant and it is also this driver's
// helper: every variant that cannot read a remaining expiry for itself borrows
// one of these, because the classic protocol and the meta commands share a
// connection and a parser. What that costs is a second kind of connection for
// the binary variant and for the adapter, which MAPPING.md states.
type textClient struct {
	asciiBase
}

// newTextClient builds the classic text client, placing keys by the given rule.
//
// The rule is a parameter because this type is two things: the text protocol
// variant, which places keys by ketama like the rest of this driver, and the
// helper the binary variant and the adapter borrow, which has to place a key
// where the client it is serving would.
func newTextClient(cfg Config, d dialer, where placement) *textClient {
	t := &textClient{}
	newASCIIBase(&t.asciiBase, ProtocolText, cfg, d, where)
	return t
}

// features says what the classic text protocol can express.
//
// It cannot ask whether a key exists without fetching it, and no classic
// command returns a remaining expiry. It has gets and cas, so a write can be
// conditioned on a token, and it has no conditional delete at all, which is why
// this variant claims no version: the portable compare-and-swap interface needs
// both halves and this protocol has one.
func (t *textClient) features() protocolFeatures {
	return protocolFeatures{casWrite: true, stats: true}
}

// get reads one key, asking for the compare-and-swap token when the caller
// wants one.
func (t *textClient) get(ctx context.Context, key string, withCAS bool) (item, bool, error) {
	verb := "get "
	if withCAS {
		verb = "gets "
	}
	var (
		out   item
		found bool
	)
	err := t.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, verb, key, ""); err != nil {
			return err
		}
		return t.streamValues(c.rw.Reader, func(it item) {
			if !found {
				out, found = it, true
			}
		})
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// getMany reads several keys, one request per server that owns any of them.
//
// The keys of one server go in one command, which is what the protocol's
// multiple-key get is for: the server reads them all and answers with one
// stream of values and one END, so a batch of a hundred keys held by one server
// is one round trip. Several servers are visited one after another rather than
// at once, which is a cost this variant pays and MAPPING.md records.
func (t *textClient) getMany(ctx context.Context, keys []string, fn func(item)) error {
	grouped, err := t.pools.group(keys)
	if err != nil {
		return err
	}
	for index, group := range grouped {
		if len(group) == 0 {
			continue
		}
		err := t.withPool(ctx, t.pools.pools[index], func(c *conn) error {
			if _, err := c.rw.WriteString("gets"); err != nil {
				return err
			}
			for _, key := range group {
				if err := c.rw.WriteByte(' '); err != nil {
					return err
				}
				if _, err := c.rw.WriteString(key); err != nil {
					return err
				}
			}
			if _, err := c.rw.WriteString("\r\n"); err != nil {
				return err
			}
			if err := c.flush(); err != nil {
				return err
			}
			return t.streamValues(c.rw.Reader, fn)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// streamValues reads VALUE lines until END.
//
// It is the whole of the classic protocol's retrieval framing, and it is one
// function because the four commands that return values, get, gets, gat and
// gats, all end the same way. The end condition is the part that has to be
// right: a reader that stopped at the first value would leave the rest of the
// stream on the connection for whoever took it next, which is how one caller
// comes to read another caller's value.
func (t *textClient) streamValues(r *bufio.Reader, fn func(item)) error {
	for {
		line, err := readLine(r)
		if err != nil {
			return err
		}
		switch {
		case lineIs(line, replyEnd):
			return nil
		case linePrefix(line, replyValuePrefix):
			it, err := t.readValue(r, line[len(replyValuePrefix):])
			if err != nil {
				return err
			}
			fn(it)
		default:
			return t.replyError(line, "a value or END")
		}
	}
}

// readValue reads one VALUE line and the body that follows it.
func (t *textClient) readValue(r *bufio.Reader, rest []byte) (item, error) {
	key, rest := nextToken(rest)
	flagsToken, rest := nextToken(rest)
	sizeToken, rest := nextToken(rest)
	if len(key) == 0 || len(flagsToken) == 0 || len(sizeToken) == 0 {
		return item{}, protocolErr(t.label, "a VALUE line naming a key, its flags and its length")
	}
	flags, ok := parseUint(flagsToken)
	if !ok || flags > 1<<32-1 {
		return item{}, protocolErr(t.label, "a VALUE line whose flags are a thirty-two-bit number")
	}
	size, ok := parseSize(sizeToken)
	if !ok {
		return item{}, protocolErr(t.label, "a VALUE line whose length is a number")
	}

	var cas uint64
	if casToken, _ := nextToken(rest); len(casToken) > 0 {
		cas, ok = parseUint(casToken)
		if !ok {
			return item{}, protocolErr(t.label, "a VALUE line whose compare-and-swap token is a number")
		}
	}

	// The key is copied before the body is read rather than after it, and the
	// order is the whole of the correctness here. The line this key points into
	// is the connection's own buffer, and reading the body refills that buffer
	// as soon as the body is longer than what is left in it, which overwrites
	// the line where the key was. A copy taken afterwards is then a copy of
	// whatever the refill put there, and the caller matching a reply to the key
	// it asked for finds no such key and reports an item the server did send as
	// one that is not there. That is a whole value lost, silently, on the one
	// command whose reply is long enough to cross a buffer.
	name := string(key)

	body, err := readBody(r, size, t.valueLimit())
	if err != nil {
		return item{}, t.bodyError(err)
	}
	return item{key: name, value: body, flags: uint32(flags), cas: cas}, nil
}

// write performs one storage command.
func (t *textClient) write(ctx context.Context, r writeRequest) (writeOutcome, error) {
	verb := textVerb(r.mode)
	if r.useCAS {
		verb = "cas"
	}
	// The classic protocol returns no token from a storage command, so the
	// outcome carries none. This variant claims no version, so nothing reads
	// it.
	var out writeOutcome
	err := t.withKey(ctx, r.key, func(c *conn) error {
		header := make([]byte, 0, len(verb)+len(r.key)+48)
		header = append(header, verb...)
		header = append(header, ' ')
		header = append(header, r.key...)
		header = append(header, ' ')
		header = strconv.AppendUint(header, uint64(r.flags), 10)
		header = append(header, ' ')
		header = strconv.AppendInt(header, r.expiry, 10)
		header = append(header, ' ')
		header = strconv.AppendInt(header, int64(len(r.value)), 10)
		if r.useCAS {
			header = append(header, ' ')
			header = strconv.AppendUint(header, r.cas, 10)
		}
		header = append(header, '\r', '\n')

		if _, err := c.rw.Write(header); err != nil {
			return err
		}
		if _, err := c.rw.Write(r.value); err != nil {
			return err
		}
		if _, err := c.rw.WriteString("\r\n"); err != nil {
			return err
		}
		if err := c.flush(); err != nil {
			return err
		}

		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		out.result, err = t.storageResult(line)
		return err
	})
	if err != nil {
		return writeOutcome{}, err
	}
	return out, nil
}

// storageResult reads the one-line answer to a storage command.
func (t *textClient) storageResult(line []byte) (writeResult, error) {
	switch {
	case lineIs(line, replyStored):
		return writeStored, nil
	case lineIs(line, replyNotStored):
		return writeNotStored, nil
	case lineIs(line, replyExists):
		return writeConflict, nil
	case lineIs(line, replyNotFound):
		return writeMissing, nil
	default:
		return writeNotStored, t.replyError(line, "STORED, NOT_STORED, EXISTS or NOT_FOUND")
	}
}

// remove deletes one key.
//
// The classic protocol has no conditional delete, which is why this variant
// claims no version: refusing the call here rather than ignoring the token is
// what keeps a caller from believing a compare-and-delete happened.
func (t *textClient) remove(ctx context.Context, key string, _ uint64, useCAS bool) (writeResult, error) {
	if useCAS {
		return writeNotStored, errUnsupportedByProtocol(t.label, "delete a key only when a compare-and-swap token still matches")
	}
	result := writeNotStored
	err := t.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "delete ", key, ""); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case lineIs(line, replyDeleted):
			result = writeStored
			return nil
		case lineIs(line, replyNotFound):
			result = writeMissing
			return nil
		default:
			return t.replyError(line, "DELETED or NOT_FOUND")
		}
	})
	if err != nil {
		return writeNotStored, err
	}
	return result, nil
}

// touch sets an item's expiry without transferring it.
func (t *textClient) touch(ctx context.Context, key string, expiry int64) (bool, error) {
	found := false
	err := t.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "touch ", key, " "+strconv.FormatInt(expiry, 10)); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case lineIs(line, replyTouched):
			found = true
			return nil
		case lineIs(line, replyNotFound):
			return nil
		default:
			return t.replyError(line, "TOUCHED or NOT_FOUND")
		}
	})
	return found, err
}

// getAndTouch reads an item and sets its expiry in one command.
func (t *textClient) getAndTouch(ctx context.Context, key string, expiry int64) (item, bool, error) {
	var (
		out   item
		found bool
	)
	err := t.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "gats "+strconv.FormatInt(expiry, 10)+" ", key, ""); err != nil {
			return err
		}
		return t.streamValues(c.rw.Reader, func(it item) {
			if !found {
				out, found = it, true
			}
		})
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// counter performs one arithmetic command.
//
// The classic protocol's increment refuses a key that is not there, so the
// creating half of the portable counter is the store's business rather than
// this client's, and [protocolFeatures.counterCreate] says so.
func (t *textClient) counter(ctx context.Context, r counterRequest) (uint64, bool, error) {
	verb := "incr "
	if r.down {
		verb = "decr "
	}
	var (
		value uint64
		found bool
	)
	err := t.withKey(ctx, r.key, func(c *conn) error {
		if err := writeCommand(c, verb, r.key, " "+strconv.FormatUint(r.delta, 10)); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		if lineIs(line, replyNotFound) {
			return nil
		}
		n, ok := parseUint(line)
		if !ok {
			return t.replyError(line, "the new value or NOT_FOUND")
		}
		value, found = n, true
		return nil
	})
	return value, found, err
}

// exists is not something the classic protocol can answer.
func (t *textClient) exists(context.Context, string) (bool, error) {
	return false, errUnsupportedByProtocol(t.label, "ask whether a key is there without fetching it")
}

// remaining reads an item's remaining expiry with the meta get command.
//
// This is the one place the classic client speaks meta, and it is deliberate
// rather than accidental. No classic command returns an expiry, and
// PreserveTTL cannot be honoured without one, because every storage command
// carries an exptime that replaces it. The alternative was to claim the
// conditional writes and quietly clear the expiry, which is the kind of silence
// this repository exists to avoid. It is reached by two portable calls rather
// than one: [iqkvs.WriteOptions.PreserveTTL] and
// [iqkvs.ExpirationReader.Expiration], which every variant has because the TTL
// capability is a family and there is no way to claim a family in halves.
// MAPPING.md says why that is the portable model's decision rather than this
// protocol's, and why the existence check is not the same case.
func (t *textClient) remaining(ctx context.Context, key string) (time.Duration, bool, uint64, bool, error) {
	var (
		ttl        time.Duration
		persistent bool
		cas        uint64
		found      bool
	)
	err := t.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, " t c"); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		ttl, persistent, cas, found, err = t.parseTTLReply(line)
		return err
	})
	return ttl, persistent, cas, found, err
}

// remainingAnywhere reads an item's remaining expiry from whichever server
// holds it, by asking all of them.
//
// It exists for the one deployment where no placement rule can be trusted: a
// client the caller built and lent to [New]. The maintained client does not
// disclose the servers it holds, so this driver cannot mirror its rule against
// a list it cannot see, and a helper that guessed would ask a server that does
// not hold the key and report an item that exists as having no expiry and as
// not being there at all. Asking every server cannot be wrong that way. What it
// costs is one command per server until the item is found, which is one command
// for the single-server deployment that is the common case for a lent client.
//
// The one thing it cannot do is find a key on a server the caller did not name.
// [New] says so, because the addresses are the only list this driver has.
func (t *textClient) remainingAnywhere(ctx context.Context, key string) (time.Duration, bool, uint64, bool, error) {
	var (
		ttl        time.Duration
		persistent bool
		cas        uint64
		found      bool
		first      error
	)
	for _, p := range t.pools.pools {
		err := t.withPool(ctx, p, func(c *conn) error {
			if err := writeCommand(c, "mg ", key, " t c"); err != nil {
				return err
			}
			line, err := readLine(c.rw.Reader)
			if err != nil {
				return err
			}
			ttl, persistent, cas, found, err = t.parseTTLReply(line)
			return err
		})
		switch {
		case err != nil && first == nil:
			// A server that could not answer is remembered and the rest are
			// still asked, because the item is on one server and a failure of
			// another says nothing about it. The failure is reported only if
			// nobody had the item, where it is the difference between an item
			// that is not there and an item nobody could ask about.
			first = err
		case found:
			return ttl, persistent, cas, true, nil
		}
	}
	return 0, false, 0, false, first
}

// parseTTLReply reads the answer to a meta get that asked only for the TTL.
//
// A remaining time of minus one is the protocol's way of saying the item has no
// expiry at all, which is a different fact from an expiry of zero seconds and
// is why the answer has a separate boolean rather than a sentinel duration.
func (t *textClient) parseTTLReply(line []byte) (ttl time.Duration, persistent bool, cas uint64, found bool, err error) {
	switch {
	case lineIs(line, replyMetaMiss):
		return 0, false, 0, false, nil
	case linePrefix(line, replyMetaHit):
		flags, err := parseMetaFlags(t.label, line[len(replyMetaHit):])
		if err != nil {
			return 0, false, 0, false, err
		}
		if flags.persistent {
			return 0, true, flags.cas, true, nil
		}
		return secondsToDuration(flags.ttl), false, flags.cas, true, nil
	default:
		return 0, false, 0, false, t.replyError(line, "HD or EN")
	}
}

// textVerb is the classic storage command one mode becomes.
func textVerb(mode writeMode) string {
	switch mode {
	case modeAdd:
		return "add"
	case modeReplace:
		return "replace"
	case modeSet:
		return "set"
	default:
		return "set"
	}
}
