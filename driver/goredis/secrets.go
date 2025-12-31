package goredis

import "strings"

// redactedText is what replaces a credential in text that is about to be
// logged. It is the same marker the configuration renderer uses, so an operator
// reading either sees the same thing where a secret was.
const redactedText = "***"

// shortestCredentialRun is the shortest run of a credential this driver will
// look for in an error.
//
// A server that quotes the arguments of a command it did not understand
// truncates each of them, so the text can carry a prefix of the password rather
// than the whole of it, and a scrub that looked only for the whole would leave
// that prefix behind. Looking for shorter and shorter prefixes is how that is
// covered, and the floor is here because below it the search stops protecting
// anything: a run of a few characters occurs in text that is nobody's
// credential, and replacing it would destroy the message without hiding a
// secret that was never recoverable from that much of it.
const shortestCredentialRun = 8

// secrets returns the values in this configuration that must never appear in an
// error, a log, a trace or a metric.
//
// The password is the whole of the list because it is the whole of what leaves
// this process as an argument. The transport security material is bytes this
// driver hands to the transport and never writes into a command, so no server
// can quote it back, and the renderer already prints a byte slice's length
// rather than its contents.
func (c Config) secrets() []string {
	if c.Password == "" {
		return nil
	}
	return []string{c.Password}
}

// scrub removes this configuration's credentials from an error.
//
// It exists because of the one exchange where the password is an argument. The
// client library authenticates with HELLO and falls back to AUTH, and a server
// that does not have the command it was sent answers by quoting the arguments
// it did not understand, so the password comes back in the server's own error
// text. Several servers and protocol proxies answer exactly that, and this
// driver already has a branch for the shape, so the credential would otherwise
// reach every caller that logged the failure.
//
// go-redis makes this more necessary rather than less. It renders a failed
// command by printing the command and its arguments, so an error from the
// handshake carries the arguments of the handshake, and a caller who logged one
// would be logging their password with no server involved at all.
//
// An error whose text carried a credential is replaced rather than wrapped. A
// wrapped error is still reachable with errors.Unwrap and still prints the
// credential when somebody reaches it, and the guarantee this repository makes
// is about the error and not only about its outermost message. The cost is that
// errors.As no longer reaches the client library's type for that one error,
// which is the error that was about to put a password in a log; every other
// error keeps its chain, because the text is compared before anything is
// replaced and an error that carried no credential is returned unchanged.
func (c Config) scrub(err error) error {
	if err == nil {
		return nil
	}
	secrets := c.secrets()
	if len(secrets) == 0 {
		return err
	}
	text, found := scrubText(err.Error(), secrets)
	if !found {
		return err
	}
	return &scrubbedError{text: text}
}

// scrubText replaces every run of every secret it finds, and reports whether it
// replaced anything.
//
// It works from the longest run down so that a text carrying the whole of a
// credential loses the whole of it rather than a prefix, and it keeps going
// afterwards so that a text carrying two differently truncated copies loses
// both. Removing a run that was never a credential is the right way round for
// text about to be logged.
func scrubText(text string, secrets []string) (string, bool) {
	found := false
	for _, secret := range secrets {
		for length := len(secret); length >= 1; length-- {
			if length < shortestCredentialRun && length != len(secret) {
				break
			}
			run := secret[:length]
			if !strings.Contains(text, run) {
				continue
			}
			text = strings.ReplaceAll(text, run, redactedText)
			found = true
		}
	}
	return text, found
}

// scrubbedError is an error's text with the credentials taken out of it.
//
// It deliberately does not unwrap to the error it was made from: an error that
// can be unwrapped is an error somebody prints, and the whole point of this
// type is that the text it replaced is not printable anywhere. What the failure
// was is preserved in the classification the driver attaches beside it, which
// is what a caller branches on.
type scrubbedError struct{ text string }

// Error returns the text with every credential replaced.
func (e *scrubbedError) Error() string { return e.text }
