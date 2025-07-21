package memcached

import (
	"bufio"
	"context"
	"strconv"
	"time"
)

// metaClient is the meta text protocol, written here.
//
// It is the protocol memcached recommends for new clients and the one this
// driver takes by default. It is also the only one of the four that can read an
// item's remaining expiry and ask whether a key is there without transferring
// it, which is why the store it produces advertises two capabilities the others
// do not. The commands are the five the driver contract names, mg, ms, md, ma and mn,
// and the flags are the whole vocabulary: what a command does and what it
// returns are both single letters after the key.
type metaClient struct {
	asciiBase
}

// newMetaClient builds the meta client.
func newMetaClient(cfg Config, d dialer) *metaClient {
	m := &metaClient{}
	newASCIIBase(&m.asciiBase, ProtocolMeta, cfg, d, newKetamaRing(cfg.Addrs))
	return m
}

// features says what the meta protocol can express.
func (m *metaClient) features() protocolFeatures {
	return protocolFeatures{
		exists:        true,
		remaining:     true,
		casWrite:      true,
		casDelete:     true,
		counterCreate: true,
		stats:         true,
	}
}

// metaFlags is what a meta reply carried back.
//
// The protocol returns flags in the order they were asked for, and this reads
// them by letter instead, because a reader that counted positions would break
// the day a command asked for one more.
type metaFlags struct {
	size  int
	flags uint32
	cas   uint64
	// ttl is the remaining time in seconds, and persistent says the item has
	// no expiry at all, which the protocol spells as minus one and which is a
	// different fact from an expiry of zero.
	ttl        int64
	persistent bool
	opaque     int
	hasOpaque  bool
}

// get reads one key.
//
// The command is mg with the value, the client flags and the compare-and-swap
// token. the driver contract writes the mapping as "mg k v t c"; the key flag is
// omitted here because a single-key get already knows its key, and the
// remaining-time flag because the portable read does not report one. What is
// actually sent is the mapping document's Native column and a test holds it to
// the commands the server received.
func (m *metaClient) get(ctx context.Context, key string, _ bool) (item, bool, error) {
	var (
		out   item
		found bool
	)
	err := m.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, " v f c"); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		value, flags, hit, err := m.readValueReply(c.rw.Reader, line)
		if err != nil {
			return err
		}
		if hit {
			out = item{key: key, value: value, flags: flags.flags, cas: flags.cas}
			found = true
		}
		return nil
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// getMany reads several keys, pipelining one meta get per key and ending the
// batch with a no-op.
//
// This is what the meta protocol is for. Every get carries an opaque token, the
// misses are suppressed with the quiet flag so that they cost nothing on the
// wire, and mn is what says the batch is over: without it a client reading a
// pipelined batch of misses would have nothing to wait for and no way to know
// when to stop.
func (m *metaClient) getMany(ctx context.Context, keys []string, fn func(item)) error {
	grouped, err := m.pools.group(keys)
	if err != nil {
		return err
	}
	for index, group := range grouped {
		if len(group) == 0 {
			continue
		}
		err := m.withPool(ctx, m.pools.pools[index], func(c *conn) error {
			for i, key := range group {
				if _, err := c.rw.WriteString("mg "); err != nil {
					return err
				}
				if _, err := c.rw.WriteString(key); err != nil {
					return err
				}
				if _, err := c.rw.WriteString(" v f c q O"); err != nil {
					return err
				}
				if _, err := c.rw.WriteString(strconv.Itoa(i)); err != nil {
					return err
				}
				if _, err := c.rw.WriteString("\r\n"); err != nil {
					return err
				}
			}
			if _, err := c.rw.WriteString("mn\r\n"); err != nil {
				return err
			}
			if err := c.flush(); err != nil {
				return err
			}
			return m.readBatch(c.rw.Reader, group, fn)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// readBatch reads a pipelined batch until the no-op that ends it.
//
// The opaque token is what matches a reply to its request, and it is checked
// rather than trusted: a reply carrying a token outside the batch means this
// connection is no longer answering the questions that were asked on it, which
// is worse than a malformed reply and is treated as one.
func (m *metaClient) readBatch(r *bufio.Reader, group []string, fn func(item)) error {
	for {
		line, err := readLine(r)
		if err != nil {
			return err
		}
		if lineIs(line, replyMetaNoOp) {
			return nil
		}
		value, flags, hit, err := m.readValueReply(r, line)
		if err != nil {
			return err
		}
		if !hit {
			continue
		}
		if !flags.hasOpaque || flags.opaque < 0 || flags.opaque >= len(group) {
			return protocolErr(m.label, "a reply whose opaque token names one of the keys this batch asked for")
		}
		fn(item{key: group[flags.opaque], value: value, flags: flags.flags, cas: flags.cas})
	}
}

// readValueReply reads one meta reply that may carry a value.
func (m *metaClient) readValueReply(r *bufio.Reader, line []byte) (value []byte, flags metaFlags, hit bool, err error) {
	switch {
	case lineIs(line, replyMetaMiss):
		return nil, metaFlags{}, false, nil
	case linePrefix(line, replyMetaValue):
		rest := line[len(replyMetaValue):]
		sizeToken, rest := nextToken(rest)
		size, ok := parseSize(sizeToken)
		if !ok {
			return nil, metaFlags{}, false, protocolErr(m.label, "a VA line whose length is a number")
		}
		parsed, err := parseMetaFlags(m.label, rest)
		if err != nil {
			// The body has been announced and not read, so the connection can
			// no longer be framed whatever the flags said.
			return nil, metaFlags{}, false, err
		}
		parsed.size = size
		body, err := readBody(r, size, m.valueLimit())
		if err != nil {
			return nil, metaFlags{}, false, m.bodyError(err)
		}
		return body, parsed, true, nil
	case linePrefix(line, replyMetaHit):
		parsed, err := parseMetaFlags(m.label, line[len(replyMetaHit):])
		if err != nil {
			return nil, metaFlags{}, false, err
		}
		return nil, parsed, true, nil
	default:
		return nil, metaFlags{}, false, m.replyError(line, "VA, HD or EN")
	}
}

// parseMetaFlags reads the flags a meta reply carried back.
func parseMetaFlags(label Protocol, rest []byte) (metaFlags, error) {
	var out metaFlags
	for len(rest) > 0 {
		for len(rest) > 0 && rest[0] == ' ' {
			rest = rest[1:]
		}
		var token []byte
		token, rest = nextToken(rest)
		if len(token) == 0 {
			continue
		}
		argument := token[1:]
		switch token[0] {
		case 'f':
			n, ok := parseUint(argument)
			if !ok || n > 1<<32-1 {
				return metaFlags{}, protocolErr(label, "a client flags token that is a thirty-two-bit number")
			}
			out.flags = uint32(n)
		case 'c':
			n, ok := parseUint(argument)
			if !ok {
				return metaFlags{}, protocolErr(label, "a compare-and-swap token that is a number")
			}
			out.cas = n
		case 'O':
			n, ok := parseUint(argument)
			if !ok || n > 1<<31-1 {
				return metaFlags{}, protocolErr(label, "an opaque token that is a number")
			}
			out.opaque, out.hasOpaque = int(n), true
		case 't':
			if string(argument) == "-1" {
				out.persistent = true
				continue
			}
			n, ok := parseUint(argument)
			if !ok || n > uint64(maxRemainingSeconds) {
				return metaFlags{}, protocolErr(label, "a remaining time that is a number or minus one")
			}
			out.ttl = int64(n)
		default:
			// A flag this driver did not ask for is the server's business:
			// meta responses gain flags between versions, and refusing an
			// unknown one would make this client fail against a newer server
			// for no reason.
		}
	}
	return out, nil
}

// write performs one meta set.
//
// The mode token is where this driver differs from what the driver contract writes
// down. The design gives Create as "ms ... MA"; the protocol document at
// the pinned version gives MA as append and ME as add, so Create is ms with ME
// here. A wrong letter would append to a value where the caller asked to refuse
// an overwrite, which is why this one entry must match the protocol
// document to preserve add and replace semantics.
func (m *metaClient) write(ctx context.Context, r writeRequest) (writeOutcome, error) {
	var out writeOutcome
	err := m.withKey(ctx, r.key, func(c *conn) error {
		header := make([]byte, 0, len(r.key)+64)
		header = append(header, "ms "...)
		header = append(header, r.key...)
		header = append(header, ' ')
		header = strconv.AppendInt(header, int64(len(r.value)), 10)
		if mode := metaMode(r.mode); mode != 0 {
			header = append(header, ' ', 'M', mode)
		}
		header = append(header, ' ', 'T')
		header = strconv.AppendInt(header, r.expiry, 10)
		header = append(header, ' ', 'F')
		header = strconv.AppendUint(header, uint64(r.flags), 10)
		if r.useCAS {
			header = append(header, ' ', 'C')
			header = strconv.AppendUint(header, r.cas, 10)
		}
		// The new token is asked for on every write, because the portable
		// compare-and-swap returns the version it produced and a driver that
		// had to read it back afterwards would be reporting a version that
		// somebody else may already have replaced.
		header = append(header, ' ', 'c', '\r', '\n')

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
		out.result, out.cas, err = m.storageResult(line)
		return err
	})
	if err != nil {
		return writeOutcome{}, err
	}
	return out, nil
}

// storageResult reads the answer to a meta set.
func (m *metaClient) storageResult(line []byte) (writeResult, uint64, error) {
	switch {
	case linePrefix(line, replyMetaHit):
		flags, err := parseMetaFlags(m.label, line[len(replyMetaHit):])
		if err != nil {
			return writeNotStored, 0, err
		}
		return writeStored, flags.cas, nil
	case linePrefix(line, replyMetaNotStored):
		return writeNotStored, 0, nil
	case linePrefix(line, replyMetaConflict):
		return writeConflict, 0, nil
	case linePrefix(line, replyMetaNotFound):
		return writeMissing, 0, nil
	default:
		return writeNotStored, 0, m.replyError(line, "HD, NS, EX or NF")
	}
}

// remove deletes one key, conditioned on a token when the caller supplied one.
func (m *metaClient) remove(ctx context.Context, key string, cas uint64, useCAS bool) (writeResult, error) {
	result := writeNotStored
	err := m.withKey(ctx, key, func(c *conn) error {
		tail := ""
		if useCAS {
			tail = " C" + strconv.FormatUint(cas, 10)
		}
		if err := writeCommand(c, "md ", key, tail); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case linePrefix(line, replyMetaHit):
			result = writeStored
			return nil
		case linePrefix(line, replyMetaNotFound):
			result = writeMissing
			return nil
		case linePrefix(line, replyMetaConflict):
			result = writeConflict
			return nil
		default:
			return m.replyError(line, "HD, NF or EX")
		}
	})
	if err != nil {
		return writeNotStored, err
	}
	return result, nil
}

// touch sets an item's expiry without transferring it, which the meta protocol
// spells as a get that asks for no value and carries a new time.
func (m *metaClient) touch(ctx context.Context, key string, expiry int64) (bool, error) {
	found := false
	err := m.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, " T"+strconv.FormatInt(expiry, 10)); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case linePrefix(line, replyMetaHit):
			found = true
			return nil
		case lineIs(line, replyMetaMiss):
			return nil
		default:
			return m.replyError(line, "HD or EN")
		}
	})
	return found, err
}

// getAndTouch reads an item and sets its expiry in one command.
func (m *metaClient) getAndTouch(ctx context.Context, key string, expiry int64) (item, bool, error) {
	var (
		out   item
		found bool
	)
	err := m.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, " v f c T"+strconv.FormatInt(expiry, 10)); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		value, flags, hit, err := m.readValueReply(c.rw.Reader, line)
		if err != nil {
			return err
		}
		if hit {
			out = item{key: key, value: value, flags: flags.flags, cas: flags.cas}
			found = true
		}
		return nil
	})
	if err != nil {
		return item{}, false, err
	}
	return out, found, nil
}

// counter performs one meta arithmetic command.
//
// This is the one place the meta protocol saves this driver a round trip and a
// race. Every other variant has to add the key and then increment it, and two
// callers doing that at once each lose one of their increments; the initial
// value and autovivify tokens make the creation and the first value one
// command. The delta is not applied to a key the command created: the item is
// seeded with the initial value, which is why the store passes the delta as the
// initial value for a counter that starts at zero.
func (m *metaClient) counter(ctx context.Context, r counterRequest) (uint64, bool, error) {
	var (
		value uint64
		found bool
	)
	err := m.withKey(ctx, r.key, func(c *conn) error {
		tail := make([]byte, 0, 48)
		tail = append(tail, " D"...)
		tail = strconv.AppendUint(tail, r.delta, 10)
		if r.down {
			tail = append(tail, " MD"...)
		}
		if r.create {
			tail = append(tail, " N"...)
			tail = strconv.AppendInt(tail, r.expiry, 10)
			tail = append(tail, " J"...)
			tail = strconv.AppendUint(tail, r.initial, 10)
		}
		tail = append(tail, " v"...)
		if err := writeCommand(c, "ma ", r.key, string(tail)); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case linePrefix(line, replyMetaNotFound), linePrefix(line, replyMetaNotStored):
			// The key was not there and this command was not asked to create
			// it, or the creation lost to another client. Both are answers
			// rather than failures, and the store decides what to do next.
			return nil
		case linePrefix(line, replyMetaConflict):
			return nil
		case linePrefix(line, replyMetaValue):
			rest := line[len(replyMetaValue):]
			sizeToken, _ := nextToken(rest)
			size, ok := parseSize(sizeToken)
			if !ok {
				return protocolErr(m.label, "an arithmetic reply whose length is a number")
			}
			body, err := readBody(c.rw.Reader, size, m.valueLimit())
			if err != nil {
				return m.bodyError(err)
			}
			n, ok := parseUint(body)
			if !ok {
				return protocolErr(m.label, "an arithmetic reply whose value is a number")
			}
			value, found = n, true
			return nil
		default:
			return m.replyError(line, "VA, NF, NS or EX")
		}
	})
	return value, found, err
}

// exists reports whether a key is there, with a meta get that asks for no
// value.
//
// It is the only existence check in this driver, and section 16 is why: a
// driver must not answer the question with a read whose value it throws away,
// because the caller asked to avoid transferring the value and would be paying
// for it anyway. The three variants that cannot ask do not advertise it.
func (m *metaClient) exists(ctx context.Context, key string) (bool, error) {
	found := false
	err := m.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, ""); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case linePrefix(line, replyMetaHit):
			found = true
			return nil
		case lineIs(line, replyMetaMiss):
			return nil
		default:
			return m.replyError(line, "HD or EN")
		}
	})
	return found, err
}

// remaining reads an item's remaining expiry.
func (m *metaClient) remaining(ctx context.Context, key string) (time.Duration, bool, uint64, bool, error) {
	var (
		ttl        time.Duration
		persistent bool
		cas        uint64
		found      bool
	)
	err := m.withKey(ctx, key, func(c *conn) error {
		if err := writeCommand(c, "mg ", key, " t c"); err != nil {
			return err
		}
		line, err := readLine(c.rw.Reader)
		if err != nil {
			return err
		}
		switch {
		case lineIs(line, replyMetaMiss):
			return nil
		case linePrefix(line, replyMetaHit):
			flags, err := parseMetaFlags(m.label, line[len(replyMetaHit):])
			if err != nil {
				return err
			}
			found = true
			persistent = flags.persistent
			cas = flags.cas
			ttl = secondsToDuration(flags.ttl)
			return nil
		default:
			return m.replyError(line, "HD or EN")
		}
	})
	return ttl, persistent, cas, found, err
}

// metaMode is the mode letter one storage mode becomes.
//
// The letters are the protocol document's at the pinned version: E is add, R is
// replace, A is append, and set is the default and needs no letter. The
// add token E must not be confused with append token A: appending would
// modify an existing value where the caller asked to refuse an overwrite.
func metaMode(mode writeMode) byte {
	switch mode {
	case modeAdd:
		return 'E'
	case modeReplace:
		return 'R'
	case modeSet:
		return 0
	default:
		return 0
	}
}
