package memcached

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// The variables that say where the fault injector is and how it reaches the
// server.
//
// Four of them, and none has a default, because a default here would be an
// address this package invented. The development module has a resolver that
// knows the compose file's ports and refuses an address that came from neither
// it nor an explicit variable; a driver module must not require that module, so
// what this file has instead is the explicit half.
//
// The first two names are the resolver's own, which is what the resolver calls
// the toxiproxy control API and the address toxiproxy dials to reach this
// backend, so a job that exports them is setting them for both halves. The
// second two are this file's: the resolver carries the published listeners as a
// list of port pairs rather than as variables, so there is no name of its own to
// borrow for them.
//
// What sets all four is the integration target of the repository's own
// makefile, and until a reader looked, nothing did. The names appeared in no
// makefile, no compose file and no script, so these two cases skipped
// themselves on every run of `make integration` while the run reported success.
// A reader setting them by hand is what showed that they work, and the makefile
// is what stops them going quiet again.
//
// The pair of listener addresses is a pair because they are not the same
// number. A proxy is created with the address it listens on inside its
// container and a test dials the one the compose file publishes on this
// machine.
const (
	toxiproxyAddrVar     = "IQKVS_IT_TOXIPROXY_ADDR"
	memcachedUpstreamVar = "IQKVS_IT_MEMCACHED_UPSTREAM"
	proxyDialVar         = "IQKVS_IT_TOXIPROXY_PROXY_ADDR"
	proxyListenVar       = "IQKVS_IT_TOXIPROXY_PROXY_LISTEN"
)

// resetToxicName is the fault these cases apply, named so that the clearing
// step and the cases cannot disagree about what to remove.
const resetToxicName = "reset-the-answer"

// proxyName is what the proxy this file creates is called.
//
// It is fixed rather than generated so that a run killed between its fault and
// its cleanup leaves something the next run recognises and replaces, rather
// than a listener nobody owns holding the port.
const proxyName = "iqkvs-memcached-faults"

// injection is everything one of these tests needs: a control API, an address
// that reaches the server through it, and the address that reaches the server
// directly.
type injection struct {
	control *toxiproxyControl
	through string
	direct  string
}

// faultInjection prepares the proxy, or skips.
//
// It skips rather than fails when the variables are absent, because a stack
// without a fault injector in front of this backend is the ordinary case and
// the rest of the integration table still decides plenty. It fails rather than
// skips once they are present and something does not work, because at that
// point somebody meant this to run.
func faultInjection(tb testing.TB) injection {
	tb.Helper()
	addrs := integrationAddresses(tb)
	if len(addrs) != 1 {
		tb.Skipf("%s names %d servers and these cases put a proxy in front of one", memcachedAddresses, len(addrs))
	}

	api, upstream := os.Getenv(toxiproxyAddrVar), os.Getenv(memcachedUpstreamVar)
	dial, listen := os.Getenv(proxyDialVar), os.Getenv(proxyListenVar)
	if api == "" || upstream == "" || dial == "" || listen == "" {
		tb.Skipf("one of %s, %s, %s and %s is unset, so there is no fault injector in front of this server",
			toxiproxyAddrVar, memcachedUpstreamVar, proxyDialVar, proxyListenVar)
	}

	control := &toxiproxyControl{base: "http://" + api, client: &http.Client{Timeout: 10 * time.Second}}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), 30*time.Second)
	defer cancel()

	if err := control.createProxy(ctx, proxyName, listen, upstream); err != nil {
		tb.Fatalf("creating the proxy: %v", err)
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// Deleted rather than reset, because the injector is shared: a proxy
		// left behind is a service that answers differently for whoever runs
		// next, and a reset would also undo somebody else's faults.
		if err := control.deleteProxy(ctx, proxyName); err != nil {
			tb.Errorf("removing the proxy: %v", err)
		}
	})

	return injection{control: control, through: dial, direct: addrs[0]}
}

// TestIntegrationFaultsThroughTheProxy decides the two halves of the ambiguity
// model on a wire, which is the only place they differ.
//
// Section 30 divides a failed write into one that certainly did not happen
// and one that may have. Nothing inside this process can tell them apart: a
// wrapper decides that a call fails and a closed server refuses a dial, and
// both are the certain half. What makes the ambiguous half is a request that
// reached the server and an answer that did not come back, and only something
// between the two can arrange that.
//
// The middle case here is the one that could not be caused before. The other
// two are about where the boundary really is, and one of them records something
// about the apparatus that a reader would otherwise rediscover the hard way.
func TestIntegrationFaultsThroughTheProxy(t *testing.T) {
	in := faultInjection(t)

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			t.Run("ARequestThatWasNeverWrittenIsCertain", func(t *testing.T) {
				// A port nothing is listening on, which is the only thing that
				// refuses a connection outright. The proxy cannot be it, for
				// the reason the case below records, so the certain half of the
				// model is caused here without one. The failure is still a real
				// network failure rather than an injected one: the dial is
				// refused by this machine's own kernel.
				store := in.openAt(t, protocol, deadAddress(t))
				err := store.Set(t.Context(), kvtest.UniquePrefix(t)+"certain", []byte("v"))
				if err == nil {
					t.Fatal("a write to a port nothing is listening on succeeded")
				}
				var op *iqkvs.OpError
				if !errors.As(err, &op) {
					t.Fatalf("the failure is %T rather than an *iqkvs.OpError: %v", err, err)
				}
				if op.Ambiguous {
					t.Errorf("a write that could not be dialled is reported as ambiguous: %v", err)
				}
				if op.Retry != iqkvs.RetryBackoff {
					t.Errorf("a write that certainly did not happen is reported as %v rather than safe to retry", op.Retry)
				}
				if op.Kind != iqkvs.KindNotAvailable && op.Kind != iqkvs.KindTimeout {
					t.Errorf("a port nothing is listening on is classified as %v", op.Kind)
				}
			})

			t.Run("AResetAfterTheWriteIsAmbiguous", func(t *testing.T) {
				in.resetToWorking(t)
				store, prefix := in.store(t, protocol)
				warm(t, store, prefix)

				key := prefix + "ambiguous"
				// The fault is on the stream that carries the server's answer,
				// and it waits for that answer to arrive at the proxy before it
				// resets. So the request certainly reached the server and the
				// reply certainly did not reach the store, which is the shape
				// the ambiguous half of the model exists for. A fault on the
				// other stream would be a different case: it would also be
				// reported as ambiguous, and correctly, because a client cannot
				// tell a request that was dropped on the way out from one that
				// arrived.
				in.addToxic(t, toxic{
					Name: resetToxicName, Type: "reset_peer", Stream: "downstream",
					Toxicity: 1, Attributes: map[string]int{"timeout": 1},
				})
				err := store.Set(t.Context(), key, []byte("v"))
				in.removeToxic(t, resetToxicName)

				if err == nil {
					t.Fatal("a write whose answer was replaced by a reset succeeded, so the fault did not land")
				}
				var op *iqkvs.OpError
				if !errors.As(err, &op) {
					t.Fatalf("the failure is %T rather than an *iqkvs.OpError: %v", err, err)
				}
				if !op.Ambiguous {
					t.Errorf("a write the server applied and whose answer was lost is reported as certain: %v", err)
				}
				if op.Retry == iqkvs.RetryBackoff {
					t.Errorf("a write that may have been applied is reported as safe to retry: %v", err)
				}

				// And the write really did happen, which is what makes the
				// classification the right one rather than a lucky one. It is
				// read through the direct address, because the proxy is what
				// the fault was in.
				direct := in.directStore(t, protocol)
				switch _, found, err := direct.Get(t.Context(), key); {
				case err != nil:
					t.Errorf("reading the key back: %v", err)
				default:
					if !found {
						t.Error("the write was reported as ambiguous and the server does not have the key, so it was certain after all")
					}
				}
			})

			t.Run("TheProxyCannotProduceACertainFailure", func(t *testing.T) {
				// A recorded fact about the apparatus rather than about the
				// driver, and it is checked because the obvious way to write the
				// case above is to turn the proxy off and expect a refused dial,
				// which does not happen and takes an afternoon to work out.
				//
				// The compose file publishes the proxy's listener on this
				// machine, and a published port is bound by the container
				// runtime whether or not anything inside the container is
				// listening on it. So a dial always succeeds and the connection
				// is reset a moment later, which is a reset after the connection
				// was established and is therefore ambiguous, however many times
				// it is repeated. The certain half of the model is not reachable
				// through a proxy on a published port at all.
				//
				// If this ever fails, the apparatus has changed and the case
				// above should be moved onto the proxy, which would be better:
				// it would be a refusal on the path the store really uses.
				in.resetToWorking(t)
				store, prefix := in.store(t, protocol)
				warm(t, store, prefix)

				in.enable(t, false)
				t.Cleanup(func() { in.enable(t, true) })

				const attempts = 8
				for i := range attempts {
					err := store.Set(t.Context(), prefix+"attempt-"+strconv.Itoa(i), []byte("v"))
					if err == nil {
						t.Fatal("a write through a proxy that was turned off succeeded")
					}
					var op *iqkvs.OpError
					if !errors.As(err, &op) {
						t.Fatalf("failure %d is %T rather than an *iqkvs.OpError: %v", i, err, err)
					}
					if !op.Ambiguous {
						t.Fatalf("failure %d through a proxy that was turned off is certain rather than ambiguous, so this machine now refuses the dial and the certain case above can be moved onto the proxy: %v", i, err)
					}
				}
			})
		})
	}
}

// deadAddress returns an address on this machine that nothing is listening on.
//
// It is taken by opening a listener and closing it, rather than by picking a
// number, because a number picked out of the air is one somebody else's service
// may be on and a test that connected to one would be the worst kind of flake.
func deadAddress(tb testing.TB) string {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("taking a port to close: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		tb.Fatalf("closing the port: %v", err)
	}
	return addr
}

// TestIntegrationNothingIsRetriedBehindTheCaller decides section 6's claim
// about this driver by counting what the server was asked.
//
// The claim cannot be decided from inside the process. A driver that reissued a
// failed command would return the same error either way, and a wrapper counting
// calls counts the caller's calls rather than the commands. What counts commands
// is the server, which publishes cmd_set and cmd_get in its own statistics, and
// what reads them without being counted is a second connection to the direct
// address: stats is not a storage or a retrieval command, so reading it does not
// move the numbers it reports.
//
// Either side of the fault, so that what is measured is the fault's own cost
// rather than everything the store has ever done. The expectation for the three
// clients written here is one: one Set is one storage command whatever happens
// to the answer. The adapter's is recorded rather than expected, because what
// its library does with a broken connection is somebody else's code, and a
// change in it fails here rather than passing quietly.
func TestIntegrationNothingIsRetriedBehindTheCaller(t *testing.T) {
	in := faultInjection(t)

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			in.resetToWorking(t)
			in.requireQuiet(t)

			store, prefix := in.store(t, protocol)
			warm(t, store, prefix)

			before := in.stats(t)
			in.addToxic(t, toxic{
				Name: resetToxicName, Type: "reset_peer", Stream: "downstream",
				Toxicity: 1, Attributes: map[string]int{"timeout": 1},
			})
			err := store.Set(t.Context(), prefix+"counted", []byte("v"))
			in.removeToxic(t, resetToxicName)
			if err == nil {
				t.Fatal("the faulted write succeeded, so there is nothing here to count")
			}
			after := in.stats(t)

			sets := after["cmd_set"] - before["cmd_set"]
			if want := storageCommandsPerFaultedWrite(protocol); sets != want {
				t.Errorf("one write through a reset cost %d storage command(s) and this variant is recorded as costing %d; a change here is a change in what the client does behind the caller, which section 6 forbids this driver to do and records for the one variant it does not own",
					sets, want)
			}
			// Reads are counted too, because a driver that retried a failed
			// write by reading the key first would show up here and nowhere
			// else.
			if gets := after["cmd_get"] - before["cmd_get"]; gets != 0 {
				t.Errorf("a faulted write cost %d retrieval command(s), so something read the server behind the caller", gets)
			}
		})
	}
}

// storageCommandsPerFaultedWrite is how many storage commands one Set through a
// reset connection is expected to cost.
//
// One for the three clients written here, because one call is one command and
// nothing reissues it. The adapter's number is the same, and it is here as a
// recorded observation rather than as a rule: the maintained client decides for
// itself what to do with a connection it found broken, and if a version of it
// starts trying again this line is what has to change, deliberately, with the
// change stated in the memcached protocol choice.
func storageCommandsPerFaultedWrite(protocol Protocol) int64 { return 1 }

// warm sends one successful command so that the pool is holding a connection
// through the proxy when the fault arrives.
//
// Without it the first case would measure a dial rather than a request, and the
// second would have no connection for the fault to land on.
func warm(tb testing.TB, store Store, prefix string) {
	tb.Helper()
	if err := store.Set(tb.Context(), prefix+"warm", []byte("v")); err != nil {
		tb.Fatalf("warming the connection through the proxy: %v", err)
	}
}

// store opens a store that reaches the server through the proxy, and returns
// the prefix its keys are under.
func (in injection) store(tb testing.TB, protocol Protocol) (Store, string) {
	tb.Helper()
	return in.openAt(tb, protocol, in.through), kvtest.UniquePrefix(tb)
}

// directStore opens a store that reaches the server without the proxy, for
// reading back what a faulted write did or did not do.
func (in injection) directStore(tb testing.TB, protocol Protocol) Store {
	tb.Helper()
	return in.openAt(tb, protocol, in.direct)
}

// openAt opens a store against one address.
//
// The timeout is short because every case here is about a command that does not
// come back, and a case that waits the default would spend most of its time
// waiting for something it arranged.
func (in injection) openAt(tb testing.TB, protocol Protocol, addr string) Store {
	tb.Helper()
	store, err := Open(tb.Context(), Config{
		Addrs:    []string{addr},
		Protocol: protocol,
		Timeout:  2 * time.Second,
		// Off, because one of these cases opens against an address that
		// answers nothing and the store has to exist before the write that
		// fails can be made.
		DisableHealthCheck: true,
	})
	if err != nil {
		tb.Fatalf("opening against %s: %v", addr, err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// resetToWorking puts the proxy back to passing traffic through untouched.
//
// Every case starts from it rather than trusting the case before to have
// cleaned up, because a case that failed part way through did not.
func (in injection) resetToWorking(tb testing.TB) {
	tb.Helper()
	in.enable(tb, true)
	for _, name := range []string{resetToxicName} {
		if err := in.control.removeToxic(tb.Context(), proxyName, name); err != nil {
			tb.Fatalf("clearing the fault %q: %v", name, err)
		}
	}
}

// enable turns the proxy on or off.
func (in injection) enable(tb testing.TB, on bool) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), 30*time.Second)
	defer cancel()
	if err := in.control.setEnabled(ctx, proxyName, on); err != nil {
		tb.Fatalf("setting the proxy enabled to %v: %v", on, err)
	}
}

// addToxic applies a fault.
func (in injection) addToxic(tb testing.TB, t toxic) {
	tb.Helper()
	if err := in.control.addToxic(tb.Context(), proxyName, t); err != nil {
		tb.Fatalf("adding the fault %q: %v", t.Name, err)
	}
}

// removeToxic takes a fault off, and is called before the assertions so that a
// failing case does not leave the proxy broken for the next one.
func (in injection) removeToxic(tb testing.TB, name string) {
	tb.Helper()
	if err := in.control.removeToxic(tb.Context(), proxyName, name); err != nil {
		tb.Fatalf("removing the fault %q: %v", name, err)
	}
}

// stats reads the server's own counters over a connection of this test's own,
// to the direct address.
//
// Direct rather than through the proxy, because the proxy is the thing the
// faults are in, and a measurement taken through a broken connection would be
// measuring the fault.
func (in injection) stats(tb testing.TB) map[string]int64 {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", in.direct, 5*time.Second)
	if err != nil {
		tb.Fatalf("dialling %s for the statistics: %v", in.direct, err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		tb.Fatalf("setting a deadline on the statistics connection: %v", err)
	}
	if _, err := io.WriteString(conn, "stats\r\n"); err != nil {
		tb.Fatalf("asking for the statistics: %v", err)
	}

	out := make(map[string]int64, 64)
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			tb.Fatalf("reading the statistics: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "END" {
			return out
		}
		name, value, ok := strings.Cut(strings.TrimPrefix(line, "STAT "), " ")
		if !ok {
			continue
		}
		if n, err := strconv.ParseInt(value, 10, 64); err == nil {
			out[name] = n
		}
	}
}

// requireQuiet skips when somebody else is using the server.
//
// The counters this file reads belong to the server rather than to this store,
// so another program writing to the same container moves them, and a delta
// measured across that is not this driver's. It cannot be prevented on a shared
// stack and it can be noticed: two readings taken a moment apart with nothing of
// this test's own in between must be equal. Saying so and skipping is honest;
// asserting a delta that somebody else contributed to would not be.
func (in injection) requireQuiet(tb testing.TB) {
	tb.Helper()
	first := in.stats(tb)
	time.Sleep(200 * time.Millisecond)
	second := in.stats(tb)
	for _, name := range []string{"cmd_set", "cmd_get"} {
		if first[name] != second[name] {
			tb.Skipf("%s moved by %d while nothing here was running, so this server is shared with something that is using it and a delta measured against it would not be this driver's",
				name, second[name]-first[name])
		}
	}
}

// toxiproxyControl drives toxiproxy's control API.
//
// It is written against net/http and the standard library's JSON encoder
// because the API is a handful of JSON requests, and because this is a driver
// module: a client library for it would be a dependency in this module's
// allowlist, an audit obligation and a version to keep current. The development
// module has the same client for the same reason, and a driver module must not
// require that module.
type toxiproxyControl struct {
	base   string
	client *http.Client
}

// proxySpec is one listener in front of one backend.
type proxySpec struct {
	Name     string `json:"name"`
	Listen   string `json:"listen"`
	Upstream string `json:"upstream"`
	Enabled  bool   `json:"enabled"`
}

// toxic is one fault applied to a proxy. Stream is the field to get right:
// upstream carries the request towards the server and downstream the answer
// back, and which one carries the fault is what decides whether the request was
// applied.
type toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream"`
	Toxicity   float64        `json:"toxicity"`
	Attributes map[string]int `json:"attributes"`
}

// createProxy creates a proxy, replacing one of the same name left behind by an
// interrupted run.
func (c *toxiproxyControl) createProxy(ctx context.Context, name, listen, upstream string) error {
	if err := c.deleteProxy(ctx, name); err != nil {
		return err
	}
	_, err := c.call(ctx, http.MethodPost, "/proxies",
		proxySpec{Name: name, Listen: listen, Upstream: upstream, Enabled: true})
	return err
}

// deleteProxy removes a proxy and reports success when there was none.
func (c *toxiproxyControl) deleteProxy(ctx context.Context, name string) error {
	_, err := c.call(ctx, http.MethodDelete, "/proxies/"+name, nil)
	if statusOf(err) == http.StatusNotFound {
		return nil
	}
	return err
}

// setEnabled turns a proxy on or off.
func (c *toxiproxyControl) setEnabled(ctx context.Context, name string, enabled bool) error {
	_, err := c.call(ctx, http.MethodPost, "/proxies/"+name, map[string]bool{"enabled": enabled})
	return err
}

// addToxic applies a fault to a proxy.
func (c *toxiproxyControl) addToxic(ctx context.Context, proxy string, t toxic) error {
	_, err := c.call(ctx, http.MethodPost, "/proxies/"+proxy+"/toxics", t)
	return err
}

// removeToxic takes a fault off a proxy, and reports success when it was not
// there, so that a case can clear what a previous one may or may not have left.
func (c *toxiproxyControl) removeToxic(ctx context.Context, proxy, name string) error {
	_, err := c.call(ctx, http.MethodDelete, "/proxies/"+proxy+"/toxics/"+name, nil)
	if statusOf(err) == http.StatusNotFound {
		return nil
	}
	return err
}

// apiError reports a control call the injector refused.
type apiError struct {
	code    int
	method  string
	path    string
	message string
}

// Error renders the refusal, naming the call so that a reader does not have to
// guess which of a case's several control calls failed.
func (e *apiError) Error() string {
	text := "toxiproxy " + e.method + " " + e.path + ": " + strconv.Itoa(e.code)
	if e.message != "" {
		text += ": " + e.message
	}
	return text
}

// statusOf returns the status an error carries, or zero.
func statusOf(err error) int {
	var api *apiError
	if errors.As(err, &api) {
		return api.code
	}
	return 0
}

// call makes one control request and returns the body.
func (c *toxiproxyControl) call(ctx context.Context, method, path string, payload any) ([]byte, error) {
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("encoding a %s %s: %w", method, path, err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, fmt.Errorf("building a %s %s: %w", method, path, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()

	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading the answer to %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &apiError{code: resp.StatusCode, method: method, path: path, message: apiMessage(answer)}
	}
	return answer, nil
}

// apiMessage pulls the explanation out of a refusal, and falls back to the body
// when there is none, because a refusal without its reason wastes an afternoon.
func apiMessage(body []byte) string {
	var refusal struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &refusal); err == nil && refusal.Error != "" {
		return refusal.Error
	}
	return string(bytes.TrimSpace(body))
}
