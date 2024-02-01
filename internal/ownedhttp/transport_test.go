package ownedhttp_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/ownedhttp"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// server counts the connections it has open, so a test can see what a client
// left behind.
func server(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	return serve(t, handler, false)
}

// serve is server, over TLS and HTTP/2 when h2 is set.
func serve(t *testing.T, handler http.HandlerFunc, h2 bool) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var open atomic.Int64
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		switch s { //nolint:exhaustive // only the states that open and close a connection change the count
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	switch {
	case h2:
		srv.EnableHTTP2 = true
		srv.StartTLS()
	default:
		srv.Start()
	}
	t.Cleanup(srv.Close)
	return srv, &open
}

// base is a transport of the kind a store builds, one that reaches srv.
func base(srv *httptest.Server) *http.Transport {
	if srv.TLS == nil {
		return &http.Transport{}
	}
	tr := srv.Client().Transport.(*http.Transport).Clone()
	tr.ForceAttemptHTTP2 = true
	return tr
}

// held is a handler that answers a request to /held only once release is
// called or the client gives the request up, and every other request at once.
// It registers nothing: a test registers release with t.Cleanup after starting
// its server, so that release runs before the server is closed and a test that
// fails early does not leave the server waiting for a handler that never
// returns.
func held(t *testing.T) (handler http.HandlerFunc, release func()) {
	t.Helper()
	ch := make(chan struct{})
	release = sync.OnceFunc(func() { close(ch) })
	handler = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/held" {
			select {
			case <-ch:
			case <-r.Context().Done():
			}
		}
		_, _ = io.WriteString(w, "ok")
	}
	return handler, release
}

// get makes one request, reads its answer and closes it, and reports the
// protocol version it was answered in.
func get(t *testing.T, client *http.Client, url string) int {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Error(err)
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.ProtoMajor
}

func settles(open *atomic.Int64, want int64) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if open.Load() == want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return open.Load() == want
}

// An idle connection is closed by Close.
func TestCloseReleasesIdleConnections(t *testing.T) {
	srv, open := server(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	owned := ownedhttp.New(&http.Transport{})
	client := &http.Client{Transport: owned}

	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if !settles(open, 1) {
		t.Fatalf("a finished request left %d connections open, and the pool should hold one", open.Load())
	}

	owned.Close()
	if !settles(open, 0) {
		t.Errorf("Close left %d connections open", open.Load())
	}
}

// Close closes the idle connections at once even while a request is in flight:
// a request that has not finished, such as a watch's blocking query, keeps its
// own connection until it does and no other.
func TestCloseReleasesIdleConnectionsWhileARequestIsInFlight(t *testing.T) {
	handler, release := held(t)
	srv, open := server(t, handler)
	t.Cleanup(release)
	owned := ownedhttp.New(&http.Transport{})
	client := &http.Client{Transport: owned}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); get(t, client, srv.URL+"/held") }()
	if !settles(open, 1) {
		t.Fatal("the held request never reached the server")
	}
	// The held request's connection is busy, so this one dials a second
	// connection and leaves it idle in the pool.
	get(t, client, srv.URL)
	if !settles(open, 2) {
		t.Fatalf("a held request and a finished one have %d connections open, not two", open.Load())
	}

	owned.Close()
	if !settles(open, 1) {
		t.Errorf("with a request in flight, Close left %d connections open, and only that request's should be", open.Load())
	}
	release()
	wg.Wait()
	if !settles(open, 0) {
		t.Errorf("once the request in flight finished, %d connections were still open", open.Load())
	}
}

// A request still running when Close is called returns its connection to the
// pool afterwards, and that connection is closed then rather than left open.
//
// Over HTTP/1 net/http does that itself: CloseIdleConnections also closes a
// connection that comes back to the pool after it, until some request next
// asks the pool for one. Over HTTP/2 it does not, since a connection with a
// stream open at CloseIdleConnections is passed over and stays pooled when the
// stream ends, and the transport's closing of the pool when its count of
// requests returns to zero is what closes it.
func TestARequestRacingCloseDoesNotKeepItsConnection(t *testing.T) {
	for _, tc := range []struct {
		name  string
		h2    bool
		proto int
	}{{"HTTP1", false, 1}, {"HTTP2", true, 2}} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				handler, release := held(t)
				srv, open := serve(t, handler, tc.h2)
				t.Cleanup(release)
				owned := ownedhttp.New(base(srv))
				client := &http.Client{Transport: owned}

				var wg sync.WaitGroup
				var proto int
				wg.Add(1)
				go func() { defer wg.Done(); proto = get(t, client, srv.URL+"/held") }()
				if !settles(open, 1) {
					t.Fatal("the request never reached the server")
				}
				owned.Close()
				release()
				wg.Wait()

				if proto != tc.proto {
					t.Fatalf("the request was answered over HTTP/%d, and this case is HTTP/%d", proto, tc.proto)
				}
				if !settles(open, 0) {
					t.Errorf("the request that raced Close left %d connections open", open.Load())
				}
			})
		}
	}
}

// Over HTTP/1 cancelling a request closes its connection. Over HTTP/2 it
// resets only the stream, and the request returns before net/http has
// forgotten that stream. So when the count of requests reaches zero after
// Close, or Close finds it at zero just after the request returned, the
// connection still looks busy and CloseIdleConnections passes it over. The
// transport closes every connection it dialled at that moment instead.
func TestACancelledRequestDoesNotKeepItsConnectionPastClose(t *testing.T) {
	for _, tc := range []struct {
		name       string
		h2         bool
		proto      int
		closeFirst bool
	}{
		{"HTTP1/CloseThenCancel", false, 1, true},
		{"HTTP1/CancelThenClose", false, 1, false},
		{"HTTP2/CloseThenCancel", true, 2, true},
		{"HTTP2/CancelThenClose", true, 2, false},
	} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				handler, release := held(t)
				arrived := make(chan struct{}, 1)
				srv, open := serve(t, func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/held" {
						arrived <- struct{}{}
					}
					handler(w, r)
				}, tc.h2)
				t.Cleanup(release)
				owned := ownedhttp.New(base(srv))
				client := &http.Client{Transport: owned}

				// One request first, so that the held one goes on a connection the
				// pool already has and the protocol is known.
				if proto := get(t, client, srv.URL); proto != tc.proto {
					t.Fatalf("the request was answered over HTTP/%d, and this case is HTTP/%d", proto, tc.proto)
				}
				ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
				defer cancel()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/held", http.NoBody)
				if err != nil {
					t.Fatal(err)
				}
				errc := make(chan error, 1)
				go func() {
					resp, err := client.Do(req)
					if err == nil {
						_ = resp.Body.Close()
					}
					errc <- err
				}()
				select {
				case <-arrived:
				case err := <-errc:
					t.Fatalf("the held request returned before it reached the handler: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatal("the held request never reached the handler")
				}
				if got := open.Load(); got != 1 {
					t.Fatalf("a finished request and a held one have %d connections open, not one", got)
				}
				if tc.closeFirst {
					owned.Close()
				}
				cancel()
				if err := <-errc; !errors.Is(err, context.Canceled) {
					t.Fatalf("the cancelled request returned %v, not context.Canceled", err)
				}
				// In the other order Close comes only now, once the request has
				// returned and no longer counts as in flight.
				if !tc.closeFirst {
					owned.Close()
				}
				if !settles(open, 0) {
					t.Errorf("with the transport closed and the cancelled request returned, %d connections were still open", open.Load())
				}
			})
		}
	}
}

// A request that starts after Close has its connection closed when it
// finishes. Such a request is real: an operation that passed the store's own
// closed check just before Close, a retry, a call through the escape hatch. And
// CloseIdleConnections alone does not reach it, because a request asking the
// pool for a connection turns off net/http's closing of newly idle ones.
func TestARequestAfterCloseDoesNotKeepItsConnection(t *testing.T) {
	srv, open := server(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	owned := ownedhttp.New(&http.Transport{})
	client := &http.Client{Transport: owned}

	owned.Close()
	get(t, client, srv.URL)
	if !settles(open, 0) {
		t.Errorf("a request made after Close left %d connections open", open.Load())
	}
}

// A request in flight at Close and another that starts and finishes after it
// leave no connection once the first finishes too.
func TestRequestsEitherSideOfCloseLeaveNoConnection(t *testing.T) {
	handler, release := held(t)
	srv, open := server(t, handler)
	t.Cleanup(release)
	owned := ownedhttp.New(&http.Transport{})
	client := &http.Client{Transport: owned}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); get(t, client, srv.URL+"/held") }()
	if !settles(open, 1) {
		t.Fatal("the held request never reached the server")
	}
	owned.Close()
	get(t, client, srv.URL)
	release()
	wg.Wait()
	if !settles(open, 0) {
		t.Errorf("requests either side of Close left %d connections open", open.Load())
	}
}

// A request that fails before it has a response is not counted as in flight
// for ever, so Close still releases the pool.
func TestAFailedRequestIsNotInFlight(t *testing.T) {
	owned := ownedhttp.New(&http.Transport{})
	client := &http.Client{Transport: owned, Timeout: time.Second}
	if resp, err := client.Get("http://127.0.0.1:1/"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("a request to a closed port succeeded")
	}
	srv, open := server(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	owned.Close()
	if !settles(open, 0) {
		t.Errorf("after a failed request, Close left %d connections open", open.Load())
	}
}

// A base transport that dials with the deprecated Dial still dials with it,
// and its connections are still closed.
func TestABaseThatDialsWithDialKeepsItsDialler(t *testing.T) {
	srv, open := server(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	var dialled atomic.Int64
	owned := ownedhttp.New(&http.Transport{Dial: func(network, addr string) (net.Conn, error) { //nolint:staticcheck // the deprecated field is the case under test
		dialled.Add(1)
		return net.Dial(network, addr)
	}})
	client := &http.Client{Transport: owned}
	get(t, client, srv.URL)
	if dialled.Load() != 1 {
		t.Fatalf("the base's Dial was called %d times for one request, not once", dialled.Load())
	}
	owned.Close()
	if !settles(open, 0) {
		t.Errorf("Close left %d connections open", open.Load())
	}
}

// Taking over a base's dialling leaves the protocols it would have attempted
// as they were: net/http attempts HTTP/2 over a transport with no dialler and
// no TLS configuration of its own, and not over one with a TLS configuration
// unless it is told to.
func TestNewKeepsTheProtocolsTheBaseWouldHaveAttempted(t *testing.T) {
	plain := &http.Transport{}
	ownedhttp.New(plain)
	if !plain.ForceAttemptHTTP2 {
		t.Error("a base with no dialler of its own would have attempted HTTP/2, and after New it would not")
	}
	configured := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	ownedhttp.New(configured)
	if configured.ForceAttemptHTTP2 {
		t.Error("a base with its own TLS configuration would not have attempted HTTP/2, and after New it would")
	}
}

// A base transport that dials its own TLS connections is refused, because the
// connections it returns could not be kept track of.
func TestNewRefusesABaseThatDialsItsOwnTLS(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("New accepted a base transport with its own TLS dialler")
		}
	}()
	ownedhttp.New(&http.Transport{DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("not dialled")
	}})
}
