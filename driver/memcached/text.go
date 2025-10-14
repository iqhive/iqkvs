package memcached

import (
	"bufio"
	"context"
	"strconv"
	"time"
)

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
