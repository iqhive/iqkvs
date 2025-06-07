package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// controlCall is one request the client made, kept so that a test can say what
// the client sent rather than only what it returned.
type controlCall struct {
	method string
	path   string
	body   string
}

// controlAPI is a stand-in for toxiproxy's control API.
//
// The requests this client makes are the only part of driving a proxy that can
// be checked without a container, and they are the part that is easy to get
// silently wrong: a toxic on the wrong stream produces a fault of the wrong
// shape, and a proxy created on the wrong port produces no fault at all.
type controlAPI struct {
	mu      sync.Mutex
	calls   []controlCall
	status  map[string]int
	refusal string
}

func newControlAPI() *controlAPI {
	return &controlAPI{status: map[string]int{}}
}

func (a *controlAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	a.mu.Lock()
	a.calls = append(a.calls, controlCall{method: r.Method, path: r.URL.Path, body: string(body)})
	code, forced := a.status[r.Method+" "+r.URL.Path]
	refusal := a.refusal
	a.mu.Unlock()

	if forced {
		w.WriteHeader(code)
		if refusal != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"error": refusal, "status": code})
		}
		return
	}

	switch {
	case r.URL.Path == "/version":
		_, _ = io.WriteString(w, "2.12.0\n")
	case r.Method == http.MethodPost && r.URL.Path == "/proxies":
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (a *controlAPI) recorded() []controlCall {
	a.mu.Lock()
	defer a.mu.Unlock()

	out := make([]controlCall, len(a.calls))
	copy(out, a.calls)
	return out
}

// serve starts the stand-in and returns a client pointed at it.
func serve(t *testing.T, api *controlAPI) *Injector {
	t.Helper()

	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	return NewInjector(strings.TrimPrefix(server.URL, "http://"))
}

func TestInjectorCreatesAProxyOverALeftoverOne(t *testing.T) {
	api := newControlAPI()
	api.status["DELETE /proxies/redis7-faults"] = http.StatusNotFound
	client := serve(t, api)

	want := Proxy{
		Name:     "redis7-faults",
		Listen:   "0.0.0.0:8666",
		Upstream: "redis7:6379",
		Enabled:  true,
	}
	got, err := client.CreateProxy(t.Context(), want)
	if err != nil {
		t.Fatalf("creating a proxy: %v", err)
	}
	if got != want {
		t.Errorf("the proxy came back as %+v", got)
	}

	calls := api.recorded()
	if len(calls) != 2 {
		t.Fatalf("creating a proxy took %d calls: %+v", len(calls), calls)
	}
	// The leftover from an interrupted run is removed first, and its absence is
	// not an error: that is what makes a second run of a killed suite work.
	if calls[0].method != http.MethodDelete || calls[0].path != "/proxies/redis7-faults" {
		t.Errorf("the first call was %s %s", calls[0].method, calls[0].path)
	}
	if calls[1].method != http.MethodPost || calls[1].path != "/proxies" {
		t.Errorf("the second call was %s %s", calls[1].method, calls[1].path)
	}
	if !strings.Contains(calls[1].body, `"listen":"0.0.0.0:8666"`) ||
		!strings.Contains(calls[1].body, `"upstream":"redis7:6379"`) {
		t.Errorf("the proxy was created as %s", calls[1].body)
	}
}

func TestInjectorAppliesAToxicOnTheStreamItWasGiven(t *testing.T) {
	api := newControlAPI()
	client := serve(t, api)

	err := client.AddToxic(t.Context(), "redis7-faults", Toxic{
		Name: "cut-the-connection", Type: "reset_peer", Stream: "downstream", Toxicity: 1,
		Attributes: map[string]int{"timeout": 500},
	})
	if err != nil {
		t.Fatalf("applying a toxic: %v", err)
	}
	if err := client.RemoveToxic(t.Context(), "redis7-faults", "cut-the-connection"); err != nil {
		t.Fatalf("removing a toxic: %v", err)
	}

	calls := api.recorded()
	if len(calls) != 2 {
		t.Fatalf("a toxic took %d calls: %+v", len(calls), calls)
	}
	if calls[0].path != "/proxies/redis7-faults/toxics" || calls[0].method != http.MethodPost {
		t.Errorf("the toxic was applied by %s %s", calls[0].method, calls[0].path)
	}
	// The stream decides whether the request reached the backend, so it decides
	// whether the fault is the ambiguous one.
	if !strings.Contains(calls[0].body, `"stream":"downstream"`) ||
		!strings.Contains(calls[0].body, `"timeout":500`) {
		t.Errorf("the toxic was sent as %s", calls[0].body)
	}
	if calls[1].method != http.MethodDelete ||
		calls[1].path != "/proxies/redis7-faults/toxics/cut-the-connection" {
		t.Errorf("the toxic was removed by %s %s", calls[1].method, calls[1].path)
	}
}

func TestInjectorTurnsAProxyOffAndOn(t *testing.T) {
	api := newControlAPI()
	client := serve(t, api)

	if err := client.SetEnabled(t.Context(), "redis7-faults", false); err != nil {
		t.Fatalf("disabling a proxy: %v", err)
	}
	if err := client.SetEnabled(t.Context(), "redis7-faults", true); err != nil {
		t.Fatalf("enabling a proxy: %v", err)
	}

	calls := api.recorded()
	if len(calls) != 2 {
		t.Fatalf("two changes took %d calls", len(calls))
	}
	if calls[0].body != `{"enabled":false}` || calls[1].body != `{"enabled":true}` {
		t.Errorf("the changes were sent as %q and %q", calls[0].body, calls[1].body)
	}
}

func TestInjectorVersionAndReset(t *testing.T) {
	api := newControlAPI()
	client := serve(t, api)

	version, err := client.Version(t.Context())
	if err != nil {
		t.Fatalf("asking for the version: %v", err)
	}
	if version != "2.12.0" {
		t.Errorf("the version came back as %q", version)
	}
	if err := client.Reset(t.Context()); err != nil {
		t.Fatalf("resetting: %v", err)
	}
	if calls := api.recorded(); calls[1].path != "/reset" || calls[1].method != http.MethodPost {
		t.Errorf("the reset was %s %s", calls[1].method, calls[1].path)
	}
}

// A refusal that says only that something failed sends the reader to the
// container's logs, so the reason the API gave is carried out of the client.
func TestInjectorReportsWhyTheApiRefused(t *testing.T) {
	api := newControlAPI()
	api.status["POST /proxies"] = http.StatusConflict
	api.refusal = "proxy already exists"
	client := serve(t, api)

	_, err := client.CreateProxy(t.Context(), Proxy{Name: "p", Listen: "0.0.0.0:8666", Upstream: "redis7:6379"})
	if err == nil {
		t.Fatal("a refused creation reported success")
	}
	if !strings.Contains(err.Error(), "proxy already exists") || !strings.Contains(err.Error(), "409") {
		t.Errorf("the refusal reads %q", err.Error())
	}
}
