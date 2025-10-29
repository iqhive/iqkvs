package memcached

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// ProtocolError reports a reply this driver could not read.
//
// It is its own type because the four protocols fail in the same way and a
// caller wants to tell a malformed reply from a server that said no: a reply
// that does not parse means the connection is no longer in a state this driver
// understands, so the connection is discarded rather than returned to the pool,
// and that decision is made on this type.
//
// It carries what was expected and never what arrived. A reply is
// attacker-influenced bytes off a socket and an error travels into a log, so
// quoting the reply is how a log acquires whatever somebody put in a value.
type ProtocolError struct {
	// Protocol names the wire implementation that could not read the reply.
	Protocol Protocol
	// Expected says what this driver was reading when it gave up, in its own
	// words rather than in the server's.
	Expected string
}

// Error describes the failure without quoting anything the server sent.
func (e *ProtocolError) Error() string {
	return "memcached: the " + string(e.Protocol) + " protocol could not read the reply: expected " + e.Expected
}

// Is reports that a protocol failure is corrupt data, which is the portable
// sentinel for a reply that cannot be trusted.
func (e *ProtocolError) Is(target error) bool { return target == iqkvs.ErrCorrupt }

// protocolErr builds a [ProtocolError] for a reply that did not parse.
func protocolErr(p Protocol, expected string) error {
	return &ProtocolError{Protocol: p, Expected: expected}
}

// ServerError reports a SERVER_ERROR reply, which is the server declining to
// perform an operation it understood.
//
// The server's own words are kept, because they are the only diagnosis
// available and they are written by the server rather than by whoever wrote the
// value. They are bounded and stripped of anything that is not printable first,
// for the reason [sanitiseServerText] gives.
type ServerError struct {
	// Text is the server's message, bounded and printable.
	Text string
}

// Error names the failure as the server's.
func (e *ServerError) Error() string { return "memcached: the server refused the request: " + e.Text }

// UnknownCommandError reports a bare ERROR reply, which is memcached saying it
// has no command by that name.
//
// It is its own type rather than a [ServerError] because the two mean opposite
// things to a caller. A server error is this deployment declining a request it
// understood, and nothing but the deployment can change that; a bare ERROR is a
// command this build of memcached does not have, which is the portable
// unsupported answer, and the branch a caller writes for it is
// errors.Is(err, iqkvs.ErrUnsupported). A server old enough to lack the meta
// commands answers the expiry read this way on every variant, so the distinction
// is reached by ordinary use rather than only by a malformed reply.
type UnknownCommandError struct {
	// Protocol names the wire implementation whose command the server did not
	// have, because the same server may have the classic commands and not the
	// meta ones.
	Protocol Protocol
}

// Error names the failure as a command this server does not have.
func (e *UnknownCommandError) Error() string {
	return "memcached: the server does not have a command this driver issued, which was the " +
		string(e.Protocol) + " protocol's"
}

// Is reports that a missing command is the portable unsupported sentinel, so
// that a caller's one branch for an operation the backend cannot perform fires
// whether this driver or the server was the one that could not perform it.
func (e *UnknownCommandError) Is(target error) bool { return target == iqkvs.ErrUnsupported }

// ClientError reports a CLIENT_ERROR reply, which is the server saying this
// driver sent something it could not use.
//
// It is a defect in this driver or a key or value this driver should have
// refused before sending, so it is classified as invalid rather than as a
// failure of the backend.
type ClientError struct {
	// Text is the server's message, bounded and printable.
	Text string
}

// Error names the failure as this driver's.
func (e *ClientError) Error() string {
	return "memcached: the server could not use what this driver sent: " + e.Text
}

// maxServerTextBytes bounds how much of a server's message an error carries.
//
// A reply is bytes off a socket, so its length is somebody else's decision. An
// error whose text is as long as the reply is an error that can fill a log, and
// the first line of a message is where the diagnosis is.
const maxServerTextBytes = 200

// sanitiseServerText makes a server's message safe to put in an error.
//
// Two things are done to it and both matter. It is truncated, because the
// length of a reply is not this process's decision. And every byte that is not
// printable is replaced, because an error travels into a log and a log is read
// through a terminal, where a control byte is a command rather than a
// character.
func sanitiseServerText(text string) string {
	if len(text) > maxServerTextBytes {
		text = text[:maxServerTextBytes]
	}
	var b strings.Builder
	b.Grow(len(text))
	for i := range len(text) {
		c := text[i]
		if c < 0x20 || c >= 0x7f {
			b.WriteByte('?')
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// wireError reports a failure together with whether the request reached the
// socket.
//
// It exists because the ambiguity model turns on exactly that. A connection
// that was refused before anything was written means the write certainly did
// not happen; a connection lost after the request went out means nobody knows,
// and retrying a write in that state applies it twice. A driver that could not
// tell the two apart would have to assume the second for everything, which is
// safe and costs a caller every retry they could have made.
type wireError struct {
	sent bool
	err  error
}

// Error describes the failure in the words of whatever produced it.
func (e *wireError) Error() string { return e.err.Error() }

// Unwrap returns the failure underneath, so that errors.Is and errors.As reach
// the network error or the context's own.
func (e *wireError) Unwrap() error { return e.err }

// requestReachedTheSocket reports whether a failure happened after the request
// was written.
//
// Two things answer it. The three clients written here record it as they write,
// which is exact. Nothing records it for the maintained client, so the one
// signal its errors carry is used instead: a failure whose operation is the
// dial is a failure from before there was a connection to write to, and that
// much is true whoever produced it.
func requestReachedTheSocket(err error, assumed bool) bool {
	var wire *wireError
	if errors.As(err, &wire) {
		return wire.sent
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return false
	}
	return assumed
}

// classify makes the judgement every driver has to make about a failure, and
// the one that matters most: whether a write may have been applied.
//
// Everything about a transport error is [driverutil.Classify]'s decision, which
// is shared so that the four drivers of this phase answer it the same way. What
// is added here is memcached's own vocabulary, which the shared classifier
// cannot know: a server that declines an operation it understood, a server that
// says this driver sent nonsense, and a reply that did not parse.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	sent = requestReachedTheSocket(err, sent)

	if errors.Is(err, iqkvs.ErrUnsupported) {
		// Either this driver refusing an operation its protocol cannot express
		// or the server answering that it has no such command. They are the
		// same fact to a caller, they carry the same sentinel, and a kind of
		// unknown would send somebody looking for a fault that is not there.
		return driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
	}

	var server *ServerError
	if errors.As(err, &server) {
		if outOfMemory(server.Text) {
			// The server had no memory for what it was asked to hold, and
			// refused before storing anything, so a write is not ambiguous. A
			// server started with -M says so while it is full, and takes the
			// same write once items have been deleted or have expired; any
			// server says so for a moment when its eviction cannot free a
			// slot. So a retry after a pause may succeed, which is what the
			// retry class says. What the refusal cannot say is whether the
			// server will ever have room for this item in particular, and
			// over the binary protocol a value near the server's item size
			// limit is refused with the same status; see the package
			// documentation.
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
		}
		return driverutil.Classification{Kind: iqkvs.KindInternal, Retry: iqkvs.RetryNever}
	}

	if errors.As(err, new(*ClientError)) {
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	}

	if errors.Is(err, iqkvs.ErrClosed) {
		// A pool that was closed underneath an operation is this store
		// closing, which is a caller's own doing rather than anything about
		// the backend.
		return driverutil.Classification{Kind: iqkvs.KindClosed, Retry: iqkvs.RetryNever}
	}

	if errors.As(err, new(*ProtocolError)) {
		// The connection is no longer in a state this driver understands. A
		// write whose reply did not parse may well have been applied, which is
		// the ambiguity the error model exists for.
		return driverutil.Classification{
			Kind:      iqkvs.KindCorrupt,
			Retry:     iqkvs.RetryNever,
			Ambiguous: isWrite && sent,
		}
	}

	return driverutil.Classify(err, isWrite, sent)
}

// outOfMemory reports a server's refusal that says it had no memory for what it
// was asked to do.
//
// memcached says so in several places, all before anything is stored: a storage
// command whose item it could not allocate, an increment whose longer result it
// could not, and a request or a reply it had no buffer for. The binary protocol
// has one status for all of them, which the binary client turns into the text
// the others send. The comparison ignores case because the server's messages are
// not a protocol and have not always agreed about it.
func outOfMemory(text string) bool {
	return strings.Contains(strings.ToLower(text), "out of memory")
}

// wrap turns a failure into the portable error, classifying it.
//
// isWrite is half of what decides whether a failure is ambiguous: a write that
// was put on the wire and then lost its connection may have been applied, and
// nothing in this repository retries such an operation on the caller's behalf.
// The other half is whether the request reached the socket, which the failure
// itself carries, so it is not a parameter: a caller that had to pass it would
// be guessing at what only the transport knows, and the shared classifier's own
// rule is that a driver which cannot tell must assume the worse.
func (s *store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	if err == nil {
		return nil
	}
	return driverutil.Wrap(op, driverName, err, classify(err, isWrite, true))
}

// errUnsupportedByProtocol reports an operation the chosen protocol cannot
// express.
//
// Nothing a caller reaches should produce it: the descriptor a store publishes
// is built from the same table, so an operation the protocol cannot express is
// one the store does not advertise and does not have a method for. It exists so
// that the seam has an answer at all, and so that a defect in that table shows
// up as an unsupported error naming the protocol rather than as a nil
// dereference.
func errUnsupportedByProtocol(p Protocol, what string) error {
	return fmt.Errorf("%w: memcached: the %s protocol cannot %s", iqkvs.ErrUnsupported, p, what)
}

// isNotNumeric reports the server refusing to do arithmetic on a value that is
// not a number it can add to.
//
// It is not a failure. memcached's counters are unsigned decimal text, and this
// driver's are signed, so a counter that has gone below zero is stored as a
// number the server will not increment; so is anything another client wrote
// under the same key. Both mean the emulated path takes over, which is why this
// is a question rather than an error.
//
// The three clients written here report it through [ClientError], which the
// server's own reply produced. The maintained client reports it as an error
// with no type at all, so its text is the only thing there is to match on, and
// matching on the server's own wording is better than treating every refusal as
// a value that is not a number.
func isNotNumeric(err error) bool {
	if err == nil {
		return false
	}
	var client *ClientError
	if errors.As(err, &client) {
		return strings.Contains(client.Text, "non-numeric")
	}
	return strings.Contains(err.Error(), "non-numeric")
}

// isUnsupported reports an operation the chosen protocol cannot express.
func isUnsupported(err error) bool { return errors.Is(err, iqkvs.ErrUnsupported) }
