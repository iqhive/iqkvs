package memcached

import (
	"bufio"
	"strconv"
	"strings"
)

// handleText reads and answers one classic or meta command.
func (s *fakeServer) handleText(r *bufio.Reader, w *bufio.Writer) error {
	line, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	line = strings.TrimRight(line, "\r\n")
	s.record(line)

	fields := strings.Fields(line)
	if len(fields) == 0 {
		_, _ = w.WriteString("ERROR\r\n")
		return nil
	}
	switch fields[0] {
	case "get", "gets":
		s.textGet(w, fields[1:], fields[0] == "gets")
	case "gat", "gats":
		s.textGetAndTouch(w, fields[1:], fields[0] == "gats")
	case "set", "add", "replace", "append", "prepend", "cas":
		return s.textStore(r, w, fields)
	case "delete":
		s.textDelete(w, fields)
	case "touch":
		s.textTouch(w, fields)
	case "incr", "decr":
		s.textArithmetic(w, fields)
	case "stats":
		s.textStats(w, fields)
	case "flush_all":
		s.textFlush(w)
	case "version":
		_, _ = w.WriteString("VERSION 1.6.99-iqkvs-fake\r\n")
	case "quit":
		return errFakeQuit
	case "mg", "ms", "md", "ma", "mn":
		return s.handleMeta(r, w, fields)
	default:
		_, _ = w.WriteString("ERROR\r\n")
	}
	return nil
}

func (s *fakeServer) textGet(w *bufio.Writer, keys []string, withCAS bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		s.getCount++
		if it := s.liveLocked(key); it != nil {
			writeValue(w, key, it, withCAS)
		}
	}
	_, _ = w.WriteString("END\r\n")
}

func (s *fakeServer) textGetAndTouch(w *bufio.Writer, fields []string, withCAS bool) {
	if len(fields) < 2 {
		_, _ = w.WriteString("ERROR\r\n")
		return
	}
	exptime, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range fields[1:] {
		s.getCount++
		if it := s.liveLocked(key); it != nil {
			it.exptime = s.deadline(exptime)
			writeValue(w, key, it, withCAS)
		}
	}
	_, _ = w.WriteString("END\r\n")
}

func (s *fakeServer) textStore(r *bufio.Reader, w *bufio.Writer, fields []string) error {
	if len(fields) < 5 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return nil
	}
	flags, err1 := strconv.ParseUint(fields[2], 10, 32)
	exptime, err2 := strconv.ParseInt(fields[3], 10, 64)
	size, err3 := strconv.Atoi(fields[4])
	if err1 != nil || err2 != nil || err3 != nil || size < 0 {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return nil
	}
	var (
		cas    uint64
		useCAS bool
	)
	if fields[0] == "cas" {
		if len(fields) < 6 {
			_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
			return nil
		}
		cas, err1 = strconv.ParseUint(fields[5], 10, 64)
		if err1 != nil {
			_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
			return nil
		}
		useCAS = true
	}

	body, err := readN(r, size)
	if err != nil {
		return err
	}
	if int64(size) > s.itemSizeMax {
		_, _ = w.WriteString("SERVER_ERROR object too large for cache\r\n")
		return nil
	}
	if s.full() {
		_, _ = w.WriteString(outOfMemoryText)
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := fields[1]
	if fields[0] == "append" || fields[0] == "prepend" {
		it := s.liveLocked(key)
		if it == nil {
			_, _ = w.WriteString("NOT_STORED\r\n")
			return nil
		}
		switch fields[0] {
		case "append":
			it.value = append(it.value, body...)
		default:
			it.value = append(append([]byte(nil), body...), it.value...)
		}
		s.cas++
		it.cas = s.cas
		_, _ = w.WriteString("STORED\r\n")
		return nil
	}

	code, _ := s.storeLocked(fields[0], key, body, uint32(flags), exptime, cas, useCAS)
	switch code {
	case "HD":
		_, _ = w.WriteString("STORED\r\n")
	case "NS":
		_, _ = w.WriteString("NOT_STORED\r\n")
	case "EX":
		_, _ = w.WriteString("EXISTS\r\n")
	case "NF":
		_, _ = w.WriteString("NOT_FOUND\r\n")
	}
	return nil
}

func (s *fakeServer) textDelete(w *bufio.Writer, fields []string) {
	if len(fields) < 2 {
		_, _ = w.WriteString("ERROR\r\n")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.liveLocked(fields[1]) == nil {
		_, _ = w.WriteString("NOT_FOUND\r\n")
		return
	}
	delete(s.items, fields[1])
	_, _ = w.WriteString("DELETED\r\n")
}

func (s *fakeServer) textTouch(w *bufio.Writer, fields []string) {
	if len(fields) < 3 {
		_, _ = w.WriteString("ERROR\r\n")
		return
	}
	exptime, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		_, _ = w.WriteString("CLIENT_ERROR bad command line format\r\n")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.liveLocked(fields[1])
	if it == nil {
		_, _ = w.WriteString("NOT_FOUND\r\n")
		return
	}
	it.exptime = s.deadline(exptime)
	_, _ = w.WriteString("TOUCHED\r\n")
}

func (s *fakeServer) textArithmetic(w *bufio.Writer, fields []string) {
	if len(fields) < 3 {
		_, _ = w.WriteString("ERROR\r\n")
		return
	}
	delta, err := strconv.ParseUint(fields[2], 10, 64)
	if err != nil {
		_, _ = w.WriteString("CLIENT_ERROR invalid numeric delta argument\r\n")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	value, code := s.arithmeticLocked(fields[1], delta, fields[0] == "decr", false, 0, 0)
	switch {
	case code == "NF":
		_, _ = w.WriteString("NOT_FOUND\r\n")
	case strings.HasPrefix(code, "CLIENT_ERROR"):
		_, _ = w.WriteString(code + "\r\n")
	default:
		_, _ = w.WriteString(strconv.FormatUint(value, 10) + "\r\n")
	}
}

func (s *fakeServer) textStats(w *bufio.Writer, fields []string) {
	arg := ""
	if len(fields) > 1 {
		arg = fields[1]
	}
	s.mu.Lock()
	pairs := s.statsLocked(arg)
	s.mu.Unlock()
	for _, pair := range pairs {
		_, _ = w.WriteString("STAT " + pair[0] + " " + pair[1] + "\r\n")
	}
	_, _ = w.WriteString("END\r\n")
}

func (s *fakeServer) textFlush(w *bufio.Writer) {
	s.mu.Lock()
	s.items = map[string]*fakeItem{}
	s.mu.Unlock()
	_, _ = w.WriteString("OK\r\n")
}
