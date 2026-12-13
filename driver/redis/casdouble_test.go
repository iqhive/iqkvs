package redis

import (
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs/internal/rediswire"
)

// casDouble answers the two things the in-process server has no answer for, so
// that the function and the native candidates are driven by the same
// conformance run, the same contention generator and the same suite as the
// other three.
//
// It is a double and is named one, because what it decides and what it does not
// are different questions and the difference is the whole reason this comment
// is long.
//
// It decides this driver's half of both exchanges. For the function candidate:
// that the probe asks for the library by name and that the store refuses to
// open without it, that a call goes out as FCALL naming the function and its
// declared key count, that the keys and the arguments arrive where the program
// reads them, and that the reply is read the way this driver reads it. For the
// native candidate: that the comparison sent is the value the caller last saw,
// that an expiry and a kept expiry travel with it, and that a refusal is an
// outcome rather than an error. Those are properties of this code and a defect
// in any of them fails here.
//
// It decides nothing about the server's half. The function candidate's program
// runs here as an EVAL of the same source, which is the same bytes and is not
// the same delivery: whether a real server's function runtime loads the
// library, what it answers when the library is replaced underneath a running
// store, and what FCALL costs beside EVALSHA are decided by a Redis 7 or later
// and by nothing here. The native candidate's IFEQ is implemented below from
// the command's own documentation, so a server whose modifier differs from that
// reading would disagree with this double and nothing here would notice. Both
// are in the mapping document's table of what is not yet decided, beside the
// server that would decide each.
type casDouble struct {
	server *miniredis.Miniredis

	mu sync.Mutex
	// cmds is what arrived, once a test has asked for it, and peers is which
	// connection each of them arrived on. Recording is off until a test asks
	// because a benchmark cell issues millions of commands and a record of them
	// is memory nobody reads.
	//
	// The peer is kept because the in-process server runs a program's own
	// redis.call by dispatching it as though it had arrived, on a peer of its
	// own. A record taken over a scripted operation therefore carries the
	// program's body beside the call that ran it, and the two are told apart by
	// which connection they came in on rather than by guessing from the names.
	cmds      [][]string
	peers     []*server.Peer
	recording bool
	// inside counts the substitutions a peer is in the middle of. A command
	// this double dispatched in place of the one that arrived reaches the hook
	// again, and it is neither answered again nor recorded: what a test reads
	// is what this driver sent.
	inside map[*server.Peer]int
}

// double installs the double on the harness's server for the rest of the test.
func (h *harness) double(tb testing.TB) *casDouble {
	tb.Helper()
	return newCASDouble(tb, h.server)
}

// newCASDouble installs the double on one in-process server.
//
// It takes the server rather than the harness because the credential checks
// build their own, with authentication on, and the double has to reach that one
// too.
func newCASDouble(tb testing.TB, mr *miniredis.Miniredis) *casDouble {
	tb.Helper()
	d := &casDouble{server: mr, inside: map[*server.Peer]int{}}
	mr.Server().SetPreHook(d.hook)
	tb.Cleanup(func() { mr.Server().SetPreHook(nil) })
	return d
}

// record starts recording what arrives, and stops at the end of the test.
func (d *casDouble) record(tb testing.TB) *casDouble {
	tb.Helper()
	d.mu.Lock()
	d.recording = true
	d.cmds, d.peers = nil, nil
	d.mu.Unlock()
	tb.Cleanup(func() {
		d.mu.Lock()
		d.recording = false
		d.cmds, d.peers = nil, nil
		d.mu.Unlock()
	})
	return d
}

// take returns everything recorded so far and empties the record.
func (d *casDouble) take() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.cmds
	d.cmds, d.peers = nil, nil
	return out
}

// takeOutermost returns the commands this driver sent, without the ones a
// program issued from inside itself, and empties the record.
//
// The call reaches the server before anything the program it runs does, and it
// arrives on the connection this store holds, so the commands that share a peer
// with the first one are this driver's and the rest are the program running.
// Telling them apart by name could not work: a program that sets a key and a
// driver that sets a key both send SET.
func (d *casDouble) takeOutermost() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out [][]string
	if len(d.cmds) > 0 {
		connection := d.peers[0]
		for i, cmd := range d.cmds {
			if d.peers[i] == connection {
				out = append(out, cmd)
			}
		}
	}
	d.cmds, d.peers = nil, nil
	return out
}

// hook is the server's pre-dispatch hook: it records what arrived and answers
// what the emulator cannot.
func (d *casDouble) hook(peer *server.Peer, cmd string, args ...string) bool {
	if d.substituting(peer) {
		return false
	}
	d.mu.Lock()
	if d.recording {
		d.cmds = append(d.cmds, append([]string{cmd}, args...))
		d.peers = append(d.peers, peer)
	}
	d.mu.Unlock()
	return d.answer(peer, cmd, args)
}

// substituting reports whether this peer is in the middle of a substitution.
func (d *casDouble) substituting(peer *server.Peer) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inside[peer] > 0
}

// substitute dispatches a command in place of the one that arrived.
func (d *casDouble) substitute(peer *server.Peer, args []string) {
	d.mu.Lock()
	d.inside[peer]++
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.inside[peer]--
		if d.inside[peer] == 0 {
			delete(d.inside, peer)
		}
		d.mu.Unlock()
	}()
	d.server.Server().Dispatch(peer, args)
}

// answer handles one command, reporting whether it did.
func (d *casDouble) answer(peer *server.Peer, cmd string, args []string) bool {
	switch {
	case cmd == "FUNCTION" && len(args) > 0 && strings.EqualFold(args[0], "LIST"):
		// The probe asks for the library's name and looks for its revision in
		// what describes its functions, so one function is the whole of the
		// answer.
		peer.WriteLen(1)
		writeFunctionLibrary(peer, rediswire.FunctionLibraryRevision)
		return true
	case cmd == "COMMAND" && len(args) > 0 && strings.EqualFold(args[0], "DOCS"):
		// The probe reads the server's own documentation of SET and looks for
		// the modifier in it, so this answers with a reply that names it. The
		// shape is not a real server's, and it does not need to be: the probe
		// looks for the word anywhere in the reply precisely because the shape
		// changes between versions and between forks.
		peer.WriteLen(2)
		peer.WriteBulk("SET")
		peer.WriteLen(1)
		peer.WriteBulk(nativeCompareToken)
		return true
	case cmd == "FCALL":
		d.call(peer, args)
		return true
	case cmd == "SET":
		return d.compareAndSet(peer, args)
	default:
		return false
	}
}

// call runs a function of this driver's library as the script it was built
// from.
//
// The library's functions are the script mode's programs wrapped in a name, so
// running the program is running the function's body against the same keys and
// arguments. What it is not is the server's own function runtime, which is why
// the type's comment says so and the mapping document records it as owed.
func (d *casDouble) call(peer *server.Peer, args []string) {
	if len(args) < 2 {
		peer.WriteError("ERR wrong number of arguments for 'fcall' command")
		return
	}
	source, known := libraryFunction(args[0])
	if !known {
		// A library that is not loaded is what a server whose operator never
		// loaded it answers, and this driver has to report it rather than load
		// anything.
		peer.WriteError("ERR Function not found")
		return
	}
	d.substitute(peer, append([]string{"EVAL", source}, args[1:]...))
}

// libraryFunction is the source of one of the library's functions.
func libraryFunction(name string) (string, bool) {
	for _, script := range append(scriptsFor(repSidecar).all(), scriptsFor(repPlain).all()...) {
		if script.name == name {
			return script.source, true
		}
	}
	return "", false
}

// luaNativeCompareDouble is the program the double performs the native
// comparison with.
//
// It is a program rather than a read followed by a write because the command it
// stands for is indivisible and a read followed by a write is not. The
// in-process server runs a whole program under one lock, so two comparisons
// against one key cannot interleave, which is the property the candidate exists
// for: written the other way round, this double loses updates, and the
// contention generator in cascontention_test.go reports it.
//
// A refusal is the null reply, because that is what a conditional SET answers
// when it wrote nothing and what this driver reads as a comparison that did not
// hold.
const luaNativeCompareDouble = `local cur = redis.call('GET', KEYS[1])
if not cur then return false end
if cur ~= ARGV[1] then return false end
local px = tonumber(ARGV[3])
if px > 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', px)
elseif px < 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
else
  redis.call('SET', KEYS[1], ARGV[2])
end
return redis.status_reply('OK')
`

// compareAndSet performs the comparison the native candidate's SET carries, and
// declines every other SET.
//
// The semantics are the command's documentation read literally: the value is
// written when the value already stored is the one the caller passed, and
// nothing is written otherwise. An absent key matches nothing, including the
// empty value, because there is nothing there to compare with.
func (d *casDouble) compareAndSet(peer *server.Peer, args []string) bool {
	at := -1
	for i, arg := range args {
		if strings.EqualFold(arg, nativeCompareToken) {
			at = i
			break
		}
	}
	// The modifier cannot be the value: a caller who stores the word IFEQ
	// writes it as the second argument of SET, and a double that read that as a
	// comparison would answer a plain write with a comparison nobody asked for.
	// Every SET the native candidate sends carries the modifier after the
	// value, so anything earlier is a value.
	if at < 2 || at+1 >= len(args) {
		return false
	}
	expiry, ok := doubleExpiry(args[at+2:])
	if !ok {
		peer.WriteError("ERR syntax error")
		return true
	}
	d.substitute(peer, []string{
		"EVAL", luaNativeCompareDouble, "1", args[0], args[at+1], args[1], expiry,
	})
	return true
}

// doubleExpiry reads what is left of a SET after the comparison, which is the
// expiry this driver sends with it and nothing else.
//
// Anything else is a syntax error rather than a silently ignored word: a double
// that accepted more than the command does would let this driver send a SET a
// real server refuses.
func doubleExpiry(rest []string) (string, bool) {
	switch {
	case len(rest) == 0:
		return "0", true
	case len(rest) == 1 && strings.EqualFold(rest[0], "KEEPTTL"):
		return "-1", true
	case len(rest) == 2 && strings.EqualFold(rest[0], "PX"):
		if _, err := strconv.ParseInt(rest[1], 10, 64); err != nil {
			return "", false
		}
		return rest[1], true
	default:
		return "", false
	}
}
