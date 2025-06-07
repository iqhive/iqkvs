package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"
)

// Injector drives toxiproxy's control API.
//
// It is written against net/http and the standard library's JSON encoder
// because the control API is a handful of JSON requests, and a client library
// for it would be a dependency in an allowlist, an audit obligation and a
// version to keep current, all for code that fits in this file. The
// alternative was considered and rejected in exactly those terms.
//
// What it is for is the half of the fault table that cannot be reached at the
// store's own surface. A wrapper can decide that a call fails; only something
// between the client and the server can cut a connection after the request went
// out and before the answer came back, which is the one distinction the error
// model is built on.
type Injector struct {
	base   string
	client *http.Client
}

// controlTimeout bounds a control call. The API is on the loopback interface
// and answers immediately or is not there.
const controlTimeout = 10 * time.Second

// NewInjector returns a client for the control API listening at addr.
func NewInjector(addr string) *Injector {
	return &Injector{
		base:   "http://" + addr,
		client: &http.Client{Timeout: controlTimeout},
	}
}

// Proxy is one listener in front of one backend.
type Proxy struct {
	// Name identifies the proxy in the control API. A test names its own, so
	// that a leftover from an interrupted run can be recognised and replaced.
	Name string `json:"name"`
	// Listen is the address the proxy accepts on, inside the container. It is
	// not the address a test dials: the compose file publishes it on a
	// different port of this machine, and [ProxyPort] carries the pair.
	Listen string `json:"listen"`
	// Upstream is the address the proxy dials, on the compose network.
	Upstream string `json:"upstream"`
	// Enabled is false for a proxy that refuses connections and drops the ones
	// it has, which is how a backend is made to go away without stopping a
	// container.
	Enabled bool `json:"enabled"`
}

// Toxic is one fault applied to a proxy.
type Toxic struct {
	// Name identifies the toxic within its proxy.
	Name string `json:"name"`
	// Type is the fault: latency, reset_peer, timeout, bandwidth, limit_data,
	// slicer or slow_close.
	Type string `json:"type"`
	// Stream is upstream for the direction towards the backend and downstream
	// for the direction back. Which one carries the fault decides whether the
	// request reached the backend, so it decides whether the failure is
	// ambiguous, and it is the field to get right.
	Stream string `json:"stream"`
	// Toxicity is the proportion of connections the fault applies to, from 0
	// to 1. A fault table wants all of them.
	Toxicity float64 `json:"toxicity"`
	// Attributes are the fault's own settings, in milliseconds for the
	// timing ones and in bytes for the others.
	Attributes map[string]int `json:"attributes"`
}

// ProxyPort pairs a port the compose file publishes on this machine with the
// port the proxy listens on inside its container.
//
// Both halves are needed and they are not the same number: a proxy is created
// with the container's port, and the test dials the published one.
type ProxyPort struct {
	// Host is the port on this machine.
	Host int
	// Container is the port inside the compose network.
	Container int
}

// ProxyPorts returns the listener ports the compose file publishes for
// toxiproxy.
//
// There are three of them, which bounds how many proxied services a run can
// have at once. A test takes one by index rather than by chance, because two
// tests that picked the same port at random would fail in a way that looked
// like a fault the suite had injected.
func ProxyPorts() []ProxyPort {
	return []ProxyPort{
		{Host: 18666, Container: 8666},
		{Host: 18667, Container: 8667},
		{Host: 18668, Container: 8668},
	}
}

// Version returns the running toxiproxy's version, which is the cheapest proof
// that the control API is answering.
func (c *Injector) Version(ctx context.Context) (string, error) {
	body, err := c.call(ctx, http.MethodGet, "/version", nil)
	if err != nil {
		return "", err
	}
	return string(bytes.TrimSpace(body)), nil
}

// CreateProxy creates a proxy, replacing one of the same name left behind by an
// interrupted run.
//
// Replacing rather than failing is deliberate: a run killed between its fault
// and its cleanup leaves a proxy behind, and the next run would then fail on
// something that is not a defect in anything it is testing.
func (c *Injector) CreateProxy(ctx context.Context, p Proxy) (Proxy, error) {
	if err := c.DeleteProxy(ctx, p.Name); err != nil {
		return Proxy{}, err
	}

	body, err := c.call(ctx, http.MethodPost, "/proxies", p)
	if err != nil {
		return Proxy{}, err
	}
	var created Proxy
	if err := json.Unmarshal(body, &created); err != nil {
		return Proxy{}, fmt.Errorf("integration: toxiproxy returned a proxy that does not decode: %w", err)
	}
	return created, nil
}

// DeleteProxy removes a proxy, and reports success when there was none.
func (c *Injector) DeleteProxy(ctx context.Context, name string) error {
	_, err := c.call(ctx, http.MethodDelete, "/proxies/"+name, nil)
	var status *statusError
	if errors.As(err, &status) && status.code == http.StatusNotFound {
		return nil
	}
	return err
}

// SetEnabled turns a proxy on or off. Turning it off drops every connection
// through it and refuses new ones, which is what a backend going away looks
// like from a client.
func (c *Injector) SetEnabled(ctx context.Context, name string, enabled bool) error {
	_, err := c.call(ctx, http.MethodPost, "/proxies/"+name, map[string]bool{"enabled": enabled})
	return err
}

// AddToxic applies a fault to a proxy.
func (c *Injector) AddToxic(ctx context.Context, proxy string, t Toxic) error {
	_, err := c.call(ctx, http.MethodPost, "/proxies/"+proxy+"/toxics", t)
	return err
}

// RemoveToxic takes a fault off a proxy, and reports success when there was
// none, as [Injector.DeleteProxy] does: a caller removing a fault wants it gone
// rather than wants to know who removed it, and an attempt that was abandoned
// part way may have taken it already.
func (c *Injector) RemoveToxic(ctx context.Context, proxy, toxic string) error {
	_, err := c.call(ctx, http.MethodDelete, "/proxies/"+proxy+"/toxics/"+toxic, nil)
	var status *statusError
	if errors.As(err, &status) && status.code == http.StatusNotFound {
		return nil
	}
	return err
}

// Reset removes every toxic and re-enables every proxy.
//
// It is what a test calls when it does not know what state an interrupted run
// left, and never what one calls instead of removing its own proxy: the
// injector is shared with whatever else is running.
func (c *Injector) Reset(ctx context.Context) error {
	_, err := c.call(ctx, http.MethodPost, "/reset", nil)
	return err
}

// statusError reports a control call the API refused.
type statusError struct {
	code    int
	method  string
	path    string
	message string
}

// Error renders the refusal, naming the call so that the reader does not have
// to guess which of a test's several control calls failed.
func (e *statusError) Error() string {
	msg := "integration: toxiproxy " + e.method + " " + e.path + ": " + strconv.Itoa(e.code)
	if e.message != "" {
		msg += ": " + e.message
	}
	return msg
}

// call makes one control request and returns the body.
func (c *Injector) call(ctx context.Context, method, path string, payload any) ([]byte, error) {
	var reader io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("integration: encoding a %s %s: %w", method, path, err)
		}
		reader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return nil, fmt.Errorf("integration: building a %s %s: %w", method, path, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("integration: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("integration: reading the answer to %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &statusError{code: resp.StatusCode, method: method, path: path, message: apiMessage(body)}
	}
	return body, nil
}

// apiMessage pulls the explanation out of a refusal, and falls back to the body
// when there is none, because a refusal without its reason wastes the reader's
// afternoon.
func apiMessage(body []byte) string {
	var refusal struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &refusal); err == nil && refusal.Error != "" {
		return refusal.Error
	}
	return string(bytes.TrimSpace(body))
}

// Front puts a proxy in front of a service and returns the address on this
// machine that reaches the service through it.
//
// The proxy is deleted when the test ends, whether or not the test removed its
// toxics, because a proxy left behind is a service that answers differently for
// the next run.
func Front(tb testing.TB, name string, svc Service, port ProxyPort) (*Injector, string) {
	tb.Helper()

	control := NewInjector(Address(tb, Toxiproxy))
	upstream := Upstream(tb, svc)

	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()

	if _, err := control.CreateProxy(ctx, Proxy{
		Name:     name,
		Listen:   net.JoinHostPort("0.0.0.0", strconv.Itoa(port.Container)),
		Upstream: upstream,
		Enabled:  true,
	}); err != nil {
		tb.Fatalf("%v", err)
	}
	tb.Cleanup(func() {
		done, stop := context.WithTimeout(context.Background(), controlTimeout)
		defer stop()
		if err := control.DeleteProxy(done, name); err != nil {
			tb.Errorf("the proxy %q was left behind: %v", name, err)
		}
	})

	return control, net.JoinHostPort("127.0.0.1", strconv.Itoa(port.Host))
}
