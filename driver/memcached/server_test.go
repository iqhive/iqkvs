package memcached

import (
	"bufio"
	"encoding/binary"
	"errors"
	"github.com/iqhive/iqkvs/internal/goutil"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer is an in-process memcached, written for these tests.
//
// It exists because no container is running and because most of what this
// driver can get wrong is on the wire rather than at the seam. It speaks the
// classic text protocol, the meta commands and the binary protocol on one
// listener, chosen per connection by the first byte, which is what a real
// server does.
//
// What it does not implement, and what a test must therefore not decide here:
// there is no eviction, no slab allocator and no memory limit, so nothing here
// says anything about what a real server does when it runs out of room; there
// is no authentication; there are no statistics beyond the handful this driver
// reads; and its clock is a variable rather than the wall, which is the whole
// point of it but means it decides nothing about a real server's expiry timer.
// It is a protocol, not a deployment.
type fakeServer struct {
	listener net.Listener

	mu    sync.Mutex
	items map[string]*fakeItem
	cas   uint64
	now   time.Time
	// commands records the first line of every command that arrived, which is
	// what the mapping test holds the Native column to and what the
	// no-hidden-retry check counts.
	commands []string
	// itemSizeMax is what stats settings reports, so that a test can drive the
	// probe against a server configured with a different -I.
	itemSizeMax int64
	// noMeta makes the server answer the meta commands the way one too old to
	// have them does, which is the only way to test what Open does when the
	// protocol a caller asked for is not there.
	noMeta bool
	// refuseStores makes every storage command answer that it did not store.
	//
	// No memcached refuses a plain set for a reason this driver could provoke,
	// which is the point: a driver that discarded the reply to a set would
	// report a value as written that is not there, and the only way to decide
	// whether it reads that reply is to be a server that gives it something
	// else to read.
	refuseStores bool
	// outOfMemory makes every storage command answer that the server has no
	// memory for the item, as a server started with -M does while it is full
	// and a server whose eviction cannot free a slot does for a moment.
	outOfMemory bool
	// getCount and setCount are the two statistics section 6's no-hidden-
	// retry claim is read from.
	getCount int64
	setCount int64
	// conns are the connections the server has accepted and not seen closed.
	//
	// They are held rather than counted so that Close can end them. A handler
	// blocked reading from a client that is still there would otherwise keep
	// the server's own Close waiting for ever, and a test that shuts a server
	// down underneath a store that still holds a connection to it is exactly
	// the test that needs one.
	conns map[net.Conn]struct{}

	closed   chan struct{}
	wg       sync.WaitGroup
	closeOne sync.Once
}

// fakeItem is one stored value.
type fakeItem struct {
	value []byte
	flags uint32
	// exptime is an absolute instant on this server's own clock, or zero for
	// an item that does not expire.
	exptime time.Time
	cas     uint64
}

// newFakeServer starts a server on a loopback port and stops it when the test
// ends.
func newFakeServer(tb testing.TB) *fakeServer {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	s := &fakeServer{
		listener:    listener,
		conns:       map[net.Conn]struct{}{},
		items:       map[string]*fakeItem{},
		now:         time.Now(),
		itemSizeMax: 1024 * 1024,
		closed:      make(chan struct{}),
	}
	s.wg.Add(1)
	go s.serve()
	tb.Cleanup(s.Close)
	return s
}

// Addr is the address to configure a store with.
func (s *fakeServer) Addr() string { return s.listener.Addr().String() }

// Close stops the server and waits for its connections.
func (s *fakeServer) Close() {
	s.closeOne.Do(func() {
		close(s.closed)
		_ = s.listener.Close()
		s.mu.Lock()
		open := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			open = append(open, c)
		}
		s.mu.Unlock()
		for _, c := range open {
			_ = c.Close()
		}
	})
	s.wg.Wait()
}

// Now returns the server's clock, which is what its expiries are measured
// against.
func (s *fakeServer) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

// Advance moves the server's clock forward, which is how an expiry test is
// immediate rather than slow.
func (s *fakeServer) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = s.now.Add(d)
}

// Reset empties the server and forgets what it was asked.
func (s *fakeServer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = map[string]*fakeItem{}
	s.commands = nil
	s.getCount, s.setCount = 0, 0
}

// Commands returns what the server was asked, in order.
func (s *fakeServer) Commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.commands...)
}

// Verbs returns the first word of each command the server was asked.
func (s *fakeServer) Verbs() []string {
	commands := s.Commands()
	out := make([]string, 0, len(commands))
	for _, line := range commands {
		verb, _, _ := strings.Cut(line, " ")
		out = append(out, verb)
	}
	return out
}

// SetItemSizeMax changes what the probe reads.
func (s *fakeServer) SetItemSizeMax(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.itemSizeMax = n
}

// RefuseStores makes every storage command answer that it did not store.
//
// It is the fault a real server does not produce for a plain set, and it exists
// so that the branch which turns an unexpected refusal into an error is a
// branch something reaches.
func (s *fakeServer) RefuseStores() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuseStores = true
}

// RunOutOfMemory makes every storage command answer, until it is called again
// with false, that the server has no memory for the item, in each protocol's
// own words. Nothing is stored while it holds.
func (s *fakeServer) RunOutOfMemory(full bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outOfMemory = full
}

// full reports whether the server is answering that it has no memory.
func (s *fakeServer) full() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outOfMemory
}

// outOfMemoryText is what memcached answers a storage command it had no memory
// for, over the text and meta protocols.
const outOfMemoryText = "SERVER_ERROR out of memory storing object\r\n"

// DisableMeta makes the server answer the meta commands as a server that does
// not have them.
func (s *fakeServer) DisableMeta() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.noMeta = true
}

// Len reports how many unexpired items the server holds.
func (s *fakeServer) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for key := range s.items {
		if s.liveLocked(key) != nil {
			n++
		}
	}
	return n
}

// record notes a command for the tests that read what arrived.
func (s *fakeServer) record(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commands = append(s.commands, line)
}

// serve accepts connections until the server is closed.
func (s *fakeServer) serve() {
	defer s.wg.Done()
	for {
		c, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		goutil.StartGroup(&s.wg, func() {
			defer func() {
				_ = c.Close()
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			s.handle(c)
		})
	}
}

// handle reads commands from one connection, in whichever protocol its first
// byte announces.
func (s *fakeServer) handle(c net.Conn) {
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	for {
		first, err := r.Peek(1)
		if err != nil {
			return
		}
		switch first[0] {
		case binaryRequestMagic:
			if err := s.handleBinary(r, w); err != nil {
				return
			}
		default:
			if err := s.handleText(r, w); err != nil {
				return
			}
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// liveLocked returns an item if it is there and has not expired.
func (s *fakeServer) liveLocked(key string) *fakeItem {
	it, ok := s.items[key]
	if !ok {
		return nil
	}
	if !it.exptime.IsZero() && !s.now.Before(it.exptime) {
		delete(s.items, key)
		return nil
	}
	return it
}

// deadline turns a protocol exptime into an instant on this server's clock.
//
// It is the rule the driver's conversion exists to satisfy, written here from
// the protocol document: zero never expires, anything above the thirty-day
// boundary is an absolute Unix time, and anything else is a number of seconds
// from now. A negative value is already expired.
func (s *fakeServer) deadline(exptime int64) time.Time {
	switch {
	case exptime == 0:
		return time.Time{}
	case exptime < 0:
		return s.now.Add(-time.Second)
	case exptime > fakeRelativeLimit:
		return time.Unix(exptime, 0)
	default:
		return s.now.Add(time.Duration(exptime) * time.Second)
	}
}

// fakeRelativeLimit is the thirty-day boundary, spelled here rather than taken
// from the driver, so that a test decides the driver against the protocol
// rather than against itself.
const fakeRelativeLimit = 60 * 60 * 24 * 30

// storeLocked applies one storage command and returns the reply word.
func (s *fakeServer) storeLocked(mode, key string, value []byte, flags uint32, exptime int64, cas uint64, useCAS bool) (string, uint64) {
	if s.refuseStores {
		return "NS", 0
	}
	existing := s.liveLocked(key)
	switch {
	case useCAS:
		if existing == nil {
			return "NF", 0
		}
		if existing.cas != cas {
			return "EX", 0
		}
	case mode == "add":
		if existing != nil {
			return "NS", 0
		}
	case mode == "replace":
		if existing == nil {
			return "NS", 0
		}
	}

	s.cas++
	it := &fakeItem{
		value:   append([]byte(nil), value...),
		flags:   flags,
		exptime: s.deadline(exptime),
		cas:     s.cas,
	}
	s.items[key] = it
	s.setCount++
	return "HD", it.cas
}

// arithmeticLocked applies one increment or decrement.
func (s *fakeServer) arithmeticLocked(key string, delta uint64, down, create bool, initial uint64, exptime int64) (uint64, string) {
	it := s.liveLocked(key)
	if it == nil {
		if !create {
			return 0, "NF"
		}
		s.cas++
		s.items[key] = &fakeItem{
			value:   []byte(strconv.FormatUint(initial, 10)),
			exptime: s.deadline(exptime),
			cas:     s.cas,
		}
		// The delta is not applied to an item the command created, which is
		// what both protocols that can create one do.
		return initial, "HD"
	}
	current, err := strconv.ParseUint(string(it.value), 10, 64)
	if err != nil {
		return 0, "CLIENT_ERROR cannot increment or decrement non-numeric value"
	}
	var next uint64
	switch {
	case down:
		switch {
		case current < delta:
			next = 0
		default:
			next = current - delta
		}
	default:
		next = current + delta
	}
	s.cas++
	it.value = []byte(strconv.FormatUint(next, 10))
	it.cas = s.cas
	return next, "HD"
}

// statsLocked is the handful of statistics this driver reads.
func (s *fakeServer) statsLocked(arg string) [][2]string {
	if arg == "settings" {
		return [][2]string{
			{"item_size_max", strconv.FormatInt(s.itemSizeMax, 10)},
			{"maxbytes", "67108864"},
			{"evictions", "on"},
		}
	}
	var bytes int64
	items := 0
	for key := range s.items {
		if it := s.liveLocked(key); it != nil {
			items++
			bytes += int64(len(it.value))
		}
	}
	return [][2]string{
		{"curr_items", strconv.Itoa(items)},
		{"bytes", strconv.FormatInt(bytes, 10)},
		{"cmd_get", strconv.FormatInt(s.getCount, 10)},
		{"cmd_set", strconv.FormatInt(s.setCount, 10)},
	}
}

// errFakeQuit ends a connection at the client's request.
var errFakeQuit = errors.New("quit")

// writeValue writes one classic VALUE line and its body.
func writeValue(w *bufio.Writer, key string, it *fakeItem, withCAS bool) {
	_, _ = w.WriteString("VALUE " + key + " " + strconv.FormatUint(uint64(it.flags), 10) + " " + strconv.Itoa(len(it.value)))
	if withCAS {
		_, _ = w.WriteString(" " + strconv.FormatUint(it.cas, 10))
	}
	_, _ = w.WriteString("\r\n")
	_, _ = w.Write(it.value)
	_, _ = w.WriteString("\r\n")
}

// readN reads a body and its terminator.
func readN(r *bufio.Reader, n int) ([]byte, error) {
	body := make([]byte, n+2)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body[:n], nil
}

// openConnections reports how many connections the server has accepted and not
// seen closed.
//
// It is the same number a driver counts at its own dial, taken at the other end
// of the same socket, which is what makes it usable for every variant including
// the one whose client this driver did not build.
func (s *fakeServer) openConnections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// writeBinaryReply writes one binary response.
func writeBinaryReply(w *bufio.Writer, opcode byte, status uint16, opaque uint32, cas uint64, extras, key, value []byte) {
	var header [binaryHeaderBytes]byte
	header[0] = binaryReplyMagic
	header[1] = opcode
	binary.BigEndian.PutUint16(header[2:4], uint16(len(key)))
	header[4] = byte(len(extras))
	binary.BigEndian.PutUint16(header[6:8], status)
	binary.BigEndian.PutUint32(header[8:12], uint32(len(extras)+len(key)+len(value)))
	binary.BigEndian.PutUint32(header[12:16], opaque)
	binary.BigEndian.PutUint64(header[16:24], cas)
	_, _ = w.Write(header[:])
	_, _ = w.Write(extras)
	_, _ = w.Write(key)
	_, _ = w.Write(value)
}

// handleBinary reads and answers one binary command.
func (s *fakeServer) handleBinary(r *bufio.Reader, w *bufio.Writer) error {
	var header [binaryHeaderBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	var (
		opcode    = header[1]
		keyLen    = int(binary.BigEndian.Uint16(header[2:4]))
		extrasLen = int(header[4])
		bodyLen   = int(binary.BigEndian.Uint32(header[8:12]))
		opaque    = binary.BigEndian.Uint32(header[12:16])
		cas       = binary.BigEndian.Uint64(header[16:24])
	)
	if bodyLen < keyLen+extrasLen {
		return io.ErrUnexpectedEOF
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return err
	}
	extras := body[:extrasLen]
	key := string(body[extrasLen : extrasLen+keyLen])
	value := body[extrasLen+keyLen:]
	s.record("binary:" + strconv.Itoa(int(opcode)) + " " + key)

	switch opcode {
	case binaryOpGet, binaryOpGetKQ, binaryOpGAT:
		s.binaryGet(w, opcode, opaque, key, extras)
	case binaryOpSet, binaryOpAdd, binaryOpReplace:
		s.binaryStore(w, opcode, opaque, key, value, extras, cas)
	case binaryOpDelete:
		s.binaryDelete(w, opaque, key, cas)
	case binaryOpTouch:
		s.binaryTouch(w, opaque, key, extras)
	case binaryOpIncrement, binaryOpDecrement:
		s.binaryArithmetic(w, opcode, opaque, key, extras)
	case binaryOpNoOp:
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, nil)
	case binaryOpVersion:
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, []byte("1.6.99-iqkvs-fake"))
	case binaryOpFlush:
		s.mu.Lock()
		s.items = map[string]*fakeItem{}
		s.mu.Unlock()
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, nil)
	case binaryOpStat:
		s.binaryStats(w, opaque, key)
	default:
		writeBinaryReply(w, opcode, binaryStatusUnknown, opaque, 0, nil, nil, nil)
	}
	return nil
}

func (s *fakeServer) binaryGet(w *bufio.Writer, opcode byte, opaque uint32, key string, extras []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCount++
	it := s.liveLocked(key)
	if it == nil {
		if opcode == binaryOpGetKQ {
			// A quiet get says nothing about a miss, which is what makes a
			// pipelined batch of misses cost one reply rather than one each.
			return
		}
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
		return
	}
	if opcode == binaryOpGAT && len(extras) >= 4 {
		it.exptime = s.deadline(int64(binary.BigEndian.Uint32(extras[:4])))
	}

	var flags [4]byte
	binary.BigEndian.PutUint32(flags[:], it.flags)
	replyKey := ""
	if opcode == binaryOpGetKQ {
		replyKey = key
	}
	writeBinaryReply(w, opcode, binaryStatusOK, opaque, it.cas, flags[:], []byte(replyKey), it.value)
}

func (s *fakeServer) binaryStore(w *bufio.Writer, opcode byte, opaque uint32, key string, value, extras []byte, cas uint64) {
	if len(extras) < 8 {
		writeBinaryReply(w, opcode, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	flags := binary.BigEndian.Uint32(extras[0:4])
	exptime := int64(binary.BigEndian.Uint32(extras[4:8]))
	if int64(len(value)) > s.itemSizeMax {
		writeBinaryReply(w, opcode, binaryStatusValueTooLong, opaque, 0, nil, nil, nil)
		return
	}
	if s.full() {
		writeBinaryReply(w, opcode, binaryStatusOutOfMemory, opaque, 0, nil, nil, nil)
		return
	}

	mode := "set"
	switch opcode {
	case binaryOpAdd:
		mode = "add"
	case binaryOpReplace:
		mode = "replace"
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	code, newCAS := s.storeLocked(mode, key, value, flags, exptime, cas, cas != 0)
	switch code {
	case "HD":
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, newCAS, nil, nil, nil)
	case "NS":
		if mode == "add" {
			// The protocol has one status for an add that found the key and
			// for a compare-and-swap that lost, and which it is follows from
			// what was asked.
			writeBinaryReply(w, opcode, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
			return
		}
		writeBinaryReply(w, opcode, binaryStatusNotStored, opaque, 0, nil, nil, nil)
	case "EX":
		writeBinaryReply(w, opcode, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
	case "NF":
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	}
}

func (s *fakeServer) binaryDelete(w *bufio.Writer, opaque uint32, key string, cas uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.liveLocked(key)
	switch {
	case it == nil:
		writeBinaryReply(w, binaryOpDelete, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	case cas != 0 && it.cas != cas:
		writeBinaryReply(w, binaryOpDelete, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
	default:
		delete(s.items, key)
		writeBinaryReply(w, binaryOpDelete, binaryStatusOK, opaque, 0, nil, nil, nil)
	}
}

func (s *fakeServer) binaryTouch(w *bufio.Writer, opaque uint32, key string, extras []byte) {
	if len(extras) < 4 {
		writeBinaryReply(w, binaryOpTouch, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.liveLocked(key)
	if it == nil {
		writeBinaryReply(w, binaryOpTouch, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
		return
	}
	it.exptime = s.deadline(int64(binary.BigEndian.Uint32(extras[:4])))
	writeBinaryReply(w, binaryOpTouch, binaryStatusOK, opaque, it.cas, nil, nil, nil)
}

func (s *fakeServer) binaryArithmetic(w *bufio.Writer, opcode byte, opaque uint32, key string, extras []byte) {
	if len(extras) < 20 {
		writeBinaryReply(w, opcode, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	delta := binary.BigEndian.Uint64(extras[0:8])
	initial := binary.BigEndian.Uint64(extras[8:16])
	expiry := binary.BigEndian.Uint32(extras[16:20])

	s.mu.Lock()
	defer s.mu.Unlock()
	value, code := s.arithmeticLocked(key, delta, opcode == binaryOpDecrement,
		expiry != binaryNoCreate, initial, int64(expiry))
	switch {
	case code == "NF":
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	case code != "HD":
		writeBinaryReply(w, opcode, binaryStatusNotNumeric, opaque, 0, nil, nil, nil)
	default:
		var body [8]byte
		binary.BigEndian.PutUint64(body[:], value)
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, s.items[key].cas, nil, nil, body[:])
	}
}

func (s *fakeServer) binaryStats(w *bufio.Writer, opaque uint32, arg string) {
	s.mu.Lock()
	pairs := s.statsLocked(arg)
	s.mu.Unlock()
	for _, pair := range pairs {
		writeBinaryReply(w, binaryOpStat, binaryStatusOK, opaque, 0, nil, []byte(pair[0]), []byte(pair[1]))
	}
	writeBinaryReply(w, binaryOpStat, binaryStatusOK, opaque, 0, nil, nil, nil)
}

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
