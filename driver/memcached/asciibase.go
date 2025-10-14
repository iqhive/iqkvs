package memcached

import (
	"bufio"
	"context"
	"errors"
	"sync/atomic"
	"time"
)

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
