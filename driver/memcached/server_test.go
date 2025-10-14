package memcached

import (
	"bufio"
	"errors"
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
		s.wg.Go(func() {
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
