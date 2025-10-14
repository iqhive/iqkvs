package memcached

import (
	"bufio"
	"strconv"
	"strings"
)

// metaRequest is one meta command's flags, parsed.
type metaRequest struct {
	// order is the flags as they were sent, because the protocol returns its
	// answers in the order they were asked for.
	order []string
	value bool
	quiet bool

	mode    byte
	hasMode bool

	exptime    int64
	hasExptime bool

	vivifyTTL    int64
	hasVivifyTTL bool

	initial    uint64
	hasInitial bool

	delta    uint64
	hasDelta bool

	flags    uint32
	hasFlags bool

	cas    uint64
	hasCAS bool

	opaque string
}

// parseMetaRequest reads the flags of one meta command.
func parseMetaRequest(tokens []string) (metaRequest, bool) {
	var out metaRequest
	for _, token := range tokens {
		if token == "" {
			continue
		}
		out.order = append(out.order, token)
		argument := token[1:]
		var err error
		switch token[0] {
		case 'v':
			out.value = true
		case 'q':
			out.quiet = true
		case 'M':
			if len(argument) != 1 {
				return out, false
			}
			out.mode, out.hasMode = argument[0], true
		case 'T':
			out.exptime, err = strconv.ParseInt(argument, 10, 64)
			out.hasExptime = true
		case 'N':
			out.vivifyTTL, err = strconv.ParseInt(argument, 10, 64)
			out.hasVivifyTTL = true
		case 'J':
			out.initial, err = strconv.ParseUint(argument, 10, 64)
			out.hasInitial = true
		case 'D':
			out.delta, err = strconv.ParseUint(argument, 10, 64)
			out.hasDelta = true
		case 'F':
			var flags uint64
			flags, err = strconv.ParseUint(argument, 10, 32)
			out.flags, out.hasFlags = uint32(flags), true
		case 'C':
			out.cas, err = strconv.ParseUint(argument, 10, 64)
			out.hasCAS = true
		case 'O':
			out.opaque = argument
		case 'c', 'f', 't', 'k', 's', 'h', 'l', 'u', 'b', 'I', 'x', 'E', 'R':
			// Asked for in the response, or not something this fake acts on.
		default:
			return out, false
		}
		if err != nil {
			return out, false
		}
	}
	return out, true
}

// answer renders the response flags the request asked for, in the order they
// were asked for, which is what the protocol document specifies and what a
// client that reads them by position depends on.
func (m metaRequest) answer(key string, it *fakeItem, ttl int64) string {
	var b strings.Builder
	for _, token := range m.order {
		switch token[0] {
		case 'f':
			b.WriteString(" f")
			switch {
			case it != nil:
				b.WriteString(strconv.FormatUint(uint64(it.flags), 10))
			default:
				b.WriteString("0")
			}
		case 'c':
			b.WriteString(" c")
			switch {
			case it != nil:
				b.WriteString(strconv.FormatUint(it.cas, 10))
			default:
				b.WriteString("0")
			}
		case 't':
			b.WriteString(" t" + strconv.FormatInt(ttl, 10))
		case 'k':
			b.WriteString(" k" + key)
		case 's':
			if it != nil {
				b.WriteString(" s" + strconv.Itoa(len(it.value)))
			}
		case 'O':
			b.WriteString(" O" + m.opaque)
		}
	}
	return b.String()
}

// handleMeta reads and answers one meta command.
func (s *fakeServer) handleMeta(r *bufio.Reader, w *bufio.Writer, fields []string) error {
	s.mu.Lock()
	disabled := s.noMeta
	s.mu.Unlock()
	if disabled {
		// A server without the meta commands answers the way one answers any
		// command it does not have, which is the whole point of asking.
		_, _ = w.WriteString("ERROR\r\n")
		return nil
	}

	switch fields[0] {
	case "mn":
		_, _ = w.WriteString("MN\r\n")
		return nil
	case "mg":
		s.metaGet(w, fields)
		return nil
	case "ms":
		return s.metaSet(r, w, fields)
	case "md":
		s.metaDelete(w, fields)
		return nil
	case "ma":
		s.metaArithmetic(w, fields)
		return nil
	default:
		_, _ = w.WriteString("ERROR\r\n")
		return nil
	}
}

func (s *fakeServer) metaGet(w *bufio.Writer, fields []string) {
	if len(fields) < 2 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return
	}
	req, ok := parseMetaRequest(fields[2:])
	if !ok {
		_, _ = w.WriteString("CLIENT_ERROR invalid flag\r\n")
		return
	}
	key := fields[1]

	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCount++
	it := s.liveLocked(key)
	if it == nil {
		if !req.quiet {
			_, _ = w.WriteString("EN\r\n")
		}
		return
	}
	if req.hasExptime {
		it.exptime = s.deadline(req.exptime)
	}
	ttl := int64(-1)
	if !it.exptime.IsZero() {
		ttl = max(int64(it.exptime.Sub(s.now).Seconds()), 0)
	}
	if req.value {
		_, _ = w.WriteString("VA " + strconv.Itoa(len(it.value)) + req.answer(key, it, ttl) + "\r\n")
		_, _ = w.Write(it.value)
		_, _ = w.WriteString("\r\n")
		return
	}
	_, _ = w.WriteString("HD" + req.answer(key, it, ttl) + "\r\n")
}

func (s *fakeServer) metaSet(r *bufio.Reader, w *bufio.Writer, fields []string) error {
	if len(fields) < 3 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return nil
	}
	size, err := strconv.Atoi(fields[2])
	if err != nil || size < 0 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return nil
	}
	req, ok := parseMetaRequest(fields[3:])
	if !ok {
		_, _ = w.WriteString("CLIENT_ERROR invalid flag\r\n")
		return nil
	}
	body, readErr := readN(r, size)
	if readErr != nil {
		return readErr
	}
	if int64(size) > s.itemSizeMax {
		_, _ = w.WriteString("SERVER_ERROR object too large for cache\r\n")
		return nil
	}
	if s.full() {
		_, _ = w.WriteString(outOfMemoryText)
		return nil
	}

	mode := "set"
	switch {
	case !req.hasMode:
	case req.mode == 'E':
		mode = "add"
	case req.mode == 'R':
		mode = "replace"
	case req.mode == 'A':
		mode = "append"
	case req.mode == 'P':
		mode = "prepend"
	case req.mode == 'S':
	default:
		_, _ = w.WriteString("CLIENT_ERROR invalid mode for ms M token\r\n")
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := fields[1]
	if mode == "append" || mode == "prepend" {
		it := s.liveLocked(key)
		if it == nil {
			_, _ = w.WriteString("NS\r\n")
			return nil
		}
		switch mode {
		case "append":
			it.value = append(it.value, body...)
		default:
			it.value = append(append([]byte(nil), body...), it.value...)
		}
		s.cas++
		it.cas = s.cas
		_, _ = w.WriteString("HD" + req.answer(key, it, -1) + "\r\n")
		return nil
	}

	code, _ := s.storeLocked(mode, key, body, req.flags, req.exptime, req.cas, req.hasCAS)
	if code != "HD" {
		_, _ = w.WriteString(code + "\r\n")
		return nil
	}
	_, _ = w.WriteString("HD" + req.answer(key, s.items[key], -1) + "\r\n")
	return nil
}

func (s *fakeServer) metaDelete(w *bufio.Writer, fields []string) {
	if len(fields) < 2 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return
	}
	req, ok := parseMetaRequest(fields[2:])
	if !ok {
		_, _ = w.WriteString("CLIENT_ERROR invalid flag\r\n")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := fields[1]
	it := s.liveLocked(key)
	switch {
	case it == nil:
		_, _ = w.WriteString("NF\r\n")
	case req.hasCAS && it.cas != req.cas:
		_, _ = w.WriteString("EX\r\n")
	default:
		delete(s.items, key)
		_, _ = w.WriteString("HD\r\n")
	}
}

func (s *fakeServer) metaArithmetic(w *bufio.Writer, fields []string) {
	if len(fields) < 2 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return
	}
	req, ok := parseMetaRequest(fields[2:])
	if !ok {
		_, _ = w.WriteString("CLIENT_ERROR invalid flag\r\n")
		return
	}
	delta := uint64(1)
	if req.hasDelta {
		delta = req.delta
	}
	down := req.hasMode && (req.mode == 'D' || req.mode == '-')

	s.mu.Lock()
	defer s.mu.Unlock()
	value, code := s.arithmeticLocked(fields[1], delta, down, req.hasVivifyTTL, req.initial, req.vivifyTTL)
	switch {
	case strings.HasPrefix(code, "CLIENT_ERROR"):
		_, _ = w.WriteString(code + "\r\n")
	case code != "HD":
		_, _ = w.WriteString(code + "\r\n")
	case req.value:
		text := strconv.FormatUint(value, 10)
		_, _ = w.WriteString("VA " + strconv.Itoa(len(text)) + "\r\n" + text + "\r\n")
	default:
		_, _ = w.WriteString("HD\r\n")
	}
}
