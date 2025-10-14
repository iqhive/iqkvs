package memcached

import (
	"bufio"
	"errors"
	"io"
	"slices"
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
// bounded-allocation rule section 32 asks for by name: what this driver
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
