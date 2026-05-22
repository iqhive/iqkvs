package consul_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/hashicorp/consul/api"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"iter"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// addrVar names the configured Consul agent.
const addrVar = "IQKVS_CONSUL_ADDR"

var prefixes atomic.Int64

func agent(t testing.TB) string {
	t.Helper()
	addr := os.Getenv(addrVar)
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		t.Skipf("set IQKVS_IT=1 and %s to an agent's address to run against it", addrVar)
	}
	return addr
}

// open returns a store under a prefix of its own, cleared when the test ends.
func open(t testing.TB) *consul.Store {
	t.Helper()
	s, err := consul.Open(context.Background(), consul.Config{
		Address:    agent(t),
		Prefix:     fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1)),
		Consistent: true,
		WatchWait:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = s.Clear(context.Background())
		_ = s.Close()
	})
	return s
}

func TestConformance(t *testing.T) {
	agent(t)
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) })
}

func TestConformanceNested(t *testing.T) {
	agent(t)
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix": func(s iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(s, "nested", namespace.Options{Separator: "/"})
		},
		"Emulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store {
			return emulate.Wrap(namespace.Prefix(s, "nested", namespace.Options{Separator: "/"}))
		},
		"Faulty": func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
	} {
		t.Run(name, func(t *testing.T) {
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t)) })
		})
	}
}

func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

// A store with no prefix has the agent's whole key-value store as its scope,
// and does not offer to clear it.
func TestAnUnscopedStoreDoesNotClear(t *testing.T) {
	s, err := consul.Open(t.Context(), consul.Config{Address: agent(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Descriptor().Capabilities.Has(iqkvs.CapClear) {
		t.Error("an unscoped store claims Clear")
	}
	if err := s.Clear(t.Context()); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Clear on an unscoped store returned %v", err)
	}
	if _, ok := iqkvs.FeaturesOf(s).Clearer(); ok {
		t.Error("an unscoped store offers a Clearer")
	}
}

// A key a URL path would change is refused before any request: a store that
// can reach nothing proves it.
func TestKeyRulesAreEnforcedBeforeAnyIO(t *testing.T) {
	s, err := consul.Open(t.Context(), consul.Config{Address: agent(t), Prefix: "never-written"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, key := range []string{"", "/lead", "trail/", "a//b", "a/./b", "a/../b", "..", "\xff"} {
		if err := s.Set(context.WithoutCancel(ctx), key, []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Set(%q) returned %v, want ErrInvalidKey", key, err)
		}
	}
}

func TestConnectionStrings(t *testing.T) {
	u, err := dsn.Parse("consul://:secret@agent.example:8500/app/cache?consistent=true&dc=eu1")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := consul.ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Address != "agent.example:8500" || cfg.Token != "secret" || cfg.Datacenter != "eu1" || !cfg.Consistent {
		t.Errorf("the string read as address %q, dc %q, consistent %v", cfg.Address, cfg.Datacenter, cfg.Consistent)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("a valid configuration was refused: %v", err)
	}
	for _, bad := range []string{"consul:///app", "consul://agent/app", "consul://agent:8500/a//b"} {
		u, perr := dsn.Parse(bad)
		if perr != nil {
			continue
		}
		c, err := consul.ConfigFromDSN(u)
		if err == nil {
			err = c.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
	}
}

// A client the caller lent keeps its connections when the store is closed:
// Close closes none of them, so the caller's next request reuses the one the
// store's last request left in the pool rather than dialling another. Notes
// G's borrowed-client check asks only whether the client still works, which a
// client whose idle connections were closed still does.
func TestCloseLeavesALentClientsConnections(t *testing.T) {
	ac := api.DefaultConfig()
	ac.Address = agent(t)
	var dials atomic.Int64
	dial := ac.Transport.DialContext
	ac.Transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return dial(ctx, network, address)
	}
	c, err := api.NewClient(ac)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(ac.Transport.CloseIdleConnections)
	prefix := fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1))
	s, err := consul.Open(t.Context(), consul.Config{Client: c, Prefix: prefix})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _, _ = c.KV().DeleteTree(prefix+"/", nil) })

	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	before := dials.Load()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := c.Status().Leader(); err != nil {
		t.Fatalf("the lent client failed after Close: %v", err)
	}
	if n := dials.Load() - before; n != 0 {
		t.Errorf("Close closed the lent client's idle connections: its next request dialled %d", n)
	}
}

// secretKey is the key every refusal test uses. The fake agent quotes it in
// every refusal's body, as a real agent's message can, so a test can tell
// whether the body reached the error text.
const secretKey = "secret-key"

// fakeAgent is an HTTP server that answers /v1/status/leader with the status
// leader, as an agent with a leader does when it is 200, and every other
// request with what answer returns. It keeps the last state of every
// connection a client made to it.
type fakeAgent struct {
	srv *httptest.Server

	mu       sync.Mutex
	answer   func(r *http.Request) (int, string, http.Header)
	leader   int
	requests []*http.Request
	conns    map[net.Conn]http.ConnState
}

func newFakeAgent(t *testing.T) *fakeAgent {
	t.Helper()
	return newFakeAgentOn(t, nil)
}

// newFakeAgentOn is a fake agent serving on l, or on a port of this machine's
// loopback interface when l is nil.
func newFakeAgentOn(t *testing.T, l net.Listener) *fakeAgent {
	t.Helper()
	a := &fakeAgent{leader: http.StatusOK, conns: make(map[net.Conn]http.ConnState)}
	a.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		a.requests = append(a.requests, r.Clone(context.Background()))
		answer, leader := a.answer, a.leader
		a.mu.Unlock()
		if r.URL.Path == "/v1/status/leader" {
			w.WriteHeader(leader)
			switch leader {
			case http.StatusOK:
				_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
			default:
				_, _ = fmt.Fprintf(w, "no leader, asked about %s", secretKey)
			}
			return
		}
		code, body := http.StatusNotFound, ""
		var header http.Header
		if answer != nil {
			code, body, header = answer(r)
		}
		maps.Copy(w.Header(), header)
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	a.srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.conns[c] = state
	}
	if l != nil {
		_ = a.srv.Listener.Close()
		a.srv.Listener = l
	}
	a.srv.Start()
	t.Cleanup(a.srv.Close)
	return a
}

// connections returns how many connections clients made to the agent, and
// how many of them are still open.
func (a *fakeAgent) connections() (made, open int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, state := range a.conns {
		if state != http.StateClosed && state != http.StateHijacked {
			open++
		}
	}
	return len(a.conns), open
}

// set makes answer the agent's answer to every request but the leader's,
// which it answers as an agent with a leader does.
func (a *fakeAgent) set(answer func(r *http.Request) (int, string, http.Header)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answer, a.leader, a.requests = answer, http.StatusOK, nil
}

// refuse makes every request fail with code and a body that quotes the
// secret key.
func (a *fakeAgent) refuse(code int) {
	a.set(func(*http.Request) (int, string, http.Header) {
		return code, "refused, and the key was " + secretKey, nil
	})
	a.mu.Lock()
	defer a.mu.Unlock()
	a.leader = code
}

func (a *fakeAgent) seen() []*http.Request {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.requests)
}

func (a *fakeAgent) open(t *testing.T, adjust ...func(*consul.Config)) *consul.Store {
	t.Helper()
	cfg := consul.Config{Address: strings.TrimPrefix(a.srv.URL, "http://"), Prefix: "app", WatchWait: time.Second}
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := consul.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// listDiff describes a list of keys, or of entries, against the one expected
// by their lengths and the first position at which they differ, so that a
// failure message carries no key and no value.
func listDiff(got, want []string) string {
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	if i == len(got) && i == len(want) {
		return fmt.Sprintf("the %d entries wanted", i)
	}
	return fmt.Sprintf("%d entries (want %d, the first difference at position %d)", len(got), len(want), i)
}

func opError(t *testing.T, err error) *iqkvs.OpError {
	t.Helper()
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("got %v, not an OpError", err)
	}
	return op
}

// call is one operation of the store; write says whether the request the
// agent refuses is a write, and txn whether it is a transaction.
type call struct {
	name  string
	op    iqkvs.Operation
	write bool
	txn   bool
	run   func(ctx context.Context, s *consul.Store) error
}

func calls() []call {
	first := func(seq func(func(iqkvs.ScanEntry, error) bool)) error {
		for _, err := range seq {
			if err != nil {
				return err
			}
		}
		return nil
	}
	someVersion := iqkvs.Version{Driver: "consul", Token: []byte{0, 0, 0, 0, 0, 0, 0, 7}}
	return []call{
		{"Get", iqkvs.OpGet, false, false, func(ctx context.Context, s *consul.Store) error {
			_, _, err := s.Get(ctx, secretKey)
			return err
		}},
		{"GetVersioned", iqkvs.OpGet, false, false, func(ctx context.Context, s *consul.Store) error {
			_, _, err := s.GetVersioned(ctx, secretKey)
			return err
		}},
		{"Revision", iqkvs.OpGet, false, false, func(ctx context.Context, s *consul.Store) error {
			_, _, err := s.Revision(ctx, secretKey)
			return err
		}},
		{"Set", iqkvs.OpSet, true, false, func(ctx context.Context, s *consul.Store) error {
			return s.Set(ctx, secretKey, []byte("v"))
		}},
		{"Delete", iqkvs.OpDelete, true, false, func(ctx context.Context, s *consul.Store) error {
			return s.Delete(ctx, secretKey)
		}},
		{"CompareAndDelete", iqkvs.OpCompareAndDelete, true, false, func(ctx context.Context, s *consul.Store) error {
			_, err := s.CompareAndDelete(ctx, secretKey, someVersion)
			return err
		}},
		{"Replace", iqkvs.OpReplace, false, false, func(ctx context.Context, s *consul.Store) error {
			_, err := s.Replace(ctx, secretKey, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", iqkvs.OpIncrement, false, false, func(ctx context.Context, s *consul.Store) error {
			_, err := s.Increment(ctx, secretKey, 1, 0)
			return err
		}},
		{"Scan", iqkvs.OpScan, false, false, func(ctx context.Context, s *consul.Store) error {
			return first(s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}))
		}},
		{"ScanKeys", iqkvs.OpScan, false, false, func(ctx context.Context, s *consul.Store) error {
			return first(s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}))
		}},
		{"Keys", iqkvs.OpScan, false, false, func(ctx context.Context, s *consul.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{"Len", iqkvs.OpLen, false, false, func(ctx context.Context, s *consul.Store) error {
			_, err := s.Len(ctx)
			return err
		}},
		{"Bytes", iqkvs.OpBytes, false, false, func(ctx context.Context, s *consul.Store) error {
			_, err := s.Bytes(ctx)
			return err
		}},
		{"DeletePrefix", iqkvs.OpDelete, true, false, func(ctx context.Context, s *consul.Store) error {
			return s.DeletePrefix(ctx, "sub")
		}},
		{"Clear", iqkvs.OpClear, true, false, func(ctx context.Context, s *consul.Store) error {
			return s.Clear(ctx)
		}},
		{"Ping", iqkvs.OpPing, false, false, func(ctx context.Context, s *consul.Store) error {
			return s.Ping(ctx)
		}},
		{"Watch", iqkvs.OpWatch, false, false, func(ctx context.Context, s *consul.Store) error {
			for _, err := range s.Watch(ctx, iqkvs.WatchOptions{}) {
				return err
			}
			return nil
		}},
		{"Create", iqkvs.OpCreate, true, true, func(ctx context.Context, s *consul.Store) error {
			_, err := s.Create(ctx, secretKey, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwap", iqkvs.OpCompareAndSwap, true, true, func(ctx context.Context, s *consul.Store) error {
			_, _, err := s.CompareAndSwap(ctx, secretKey, someVersion, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"GetMany", iqkvs.OpGetMany, false, true, func(ctx context.Context, s *consul.Store) error {
			_, err := s.GetMany(ctx, []string{secretKey}, nil)
			return err
		}},
		{"AtomicSetMany", iqkvs.OpSetMany, true, true, func(ctx context.Context, s *consul.Store) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: secretKey, Value: []byte("v")}})
		}},
		{"AtomicDeleteMany", iqkvs.OpDeleteMany, true, true, func(ctx context.Context, s *consul.Store) error {
			return s.AtomicDeleteMany(ctx, []string{secretKey})
		}},
		{"SetMany", iqkvs.OpSetMany, true, true, func(ctx context.Context, s *consul.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: secretKey, Value: []byte("v")}})
		}},
		{"DeleteMany", iqkvs.OpDeleteMany, true, true, func(ctx context.Context, s *consul.Store) error {
			return s.DeleteMany(ctx, []string{secretKey})
		}},
	}
}

// Every refusal an agent can answer a request with reaches the caller as the
// operation's own error, classified by its status code where the client
// reports one (a transaction's refusal is unknown, and ambiguous for a
// write), with the agent's message, which can quote the key, left out of the
// error text.
func TestAgentRefusalsAreClassified(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t)
	for _, tc := range []struct {
		code  int
		kind  iqkvs.ErrorKind
		retry iqkvs.RetryClass
		// unavailable is a refusal that may follow a write reaching the
		// log, so a write refused with it is ambiguous and not retried.
		unavailable bool
	}{
		{http.StatusUnauthorized, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{http.StatusForbidden, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{http.StatusRequestEntityTooLarge, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{http.StatusTooManyRequests, iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{http.StatusBadRequest, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{http.StatusInternalServerError, iqkvs.KindNotAvailable, iqkvs.RetryBackoff, true},
	} {
		for _, c := range calls() {
			t.Run(fmt.Sprintf("%d/%s", tc.code, c.name), func(t *testing.T) {
				a.refuse(tc.code)
				err := c.run(t.Context(), s)
				if strings.Contains(err.Error(), secretKey) || strings.Contains(err.Error(), "refused, and") {
					t.Errorf("the agent's message reached the %d-byte error text of a refused %s", len(err.Error()), c.name)
				}
				op := opError(t, err)
				if op.Operation != c.op {
					t.Errorf("the error names %v, want %v", op.Operation, c.op)
				}
				if c.txn {
					// The client does not report a transaction's status
					// code, so the driver cannot classify it by one.
					if op.Kind != iqkvs.KindUnknown || op.Retry != iqkvs.RetryNever || op.Ambiguous != c.write {
						t.Errorf("a transaction refused with %d is %v, %v, ambiguous %v; want unknown, never, ambiguous %v",
							tc.code, op.Kind, op.Retry, op.Ambiguous, c.write)
					}
					return
				}
				kind, retry, ambiguous := tc.kind, tc.retry, false
				if tc.unavailable && c.write {
					retry, ambiguous = iqkvs.RetryUnsafe, true
				}
				if op.Kind != kind || op.Retry != retry || op.Ambiguous != ambiguous {
					t.Errorf("refused with %d: %v, %v, ambiguous %v; want %v, %v, ambiguous %v",
						tc.code, op.Kind, op.Retry, op.Ambiguous, kind, retry, ambiguous)
				}
			})
		}
	}
}

// An agent that cannot say who its leader is fails Open, and the transport
// the store built is not left behind: the connection it made is closed.
func TestOpenRefusesAnAgentWithNoLeader(t *testing.T) {
	a := newFakeAgent(t)
	a.mu.Lock()
	a.leader = http.StatusInternalServerError
	a.mu.Unlock()
	_, err := consul.Open(t.Context(), consul.Config{Address: strings.TrimPrefix(a.srv.URL, "http://")})
	op := opError(t, err)
	if op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindNotAvailable {
		t.Errorf("Open against an agent with no leader returned %v", err)
	}
	if strings.Contains(err.Error(), secretKey) {
		t.Errorf("the agent's message reached the %d-byte error text of a refused Open", len(err.Error()))
	}

	// A kept connection would sit idle in the pool for its idle timeout,
	// a minute and more, so ten seconds tells the two apart.
	made, open := a.connections()
	for deadline := time.Now().Add(10 * time.Second); open > 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		made, open = a.connections()
	}
	if made == 0 || open != 0 {
		t.Errorf("Open made %d connections to the agent and left %d open", made, open)
	}
}

// pair is the JSON an agent answers a read of one key with.
func pair(key, value string, index uint64) string {
	return fmt.Sprintf(`[{"Key":%q,"Value":%q,"ModifyIndex":%d,"CreateIndex":%d}]`,
		key, base64.StdEncoding.EncodeToString([]byte(value)), index, index)
}

// A read-and-check-and-set loop that loses every race gives up after
// CASAttempts rounds with a conflict, having tried that many check-and-sets
// and no more.
func TestLoopsGiveUpAfterCASAttempts(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t, func(c *consul.Config) { c.CASAttempts = 3 })
	for _, tc := range []struct {
		name string
		op   iqkvs.Operation
		run  func() error
	}{
		{"Replace", iqkvs.OpReplace, func() error {
			_, err := s.Replace(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", iqkvs.OpSwap, func() error { _, _, err := s.Swap(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"Increment", iqkvs.OpIncrement, func() error { _, err := s.Increment(t.Context(), "k", 1, 0); return err }},
		{"CompareAndSwapValue", iqkvs.OpCompareAndSwap, func() error {
			_, err := s.CompareAndSwapValue(t.Context(), "k", []byte("7"), []byte("8"), iqkvs.WriteOptions{})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a.set(func(r *http.Request) (int, string, http.Header) {
				if r.URL.Path == "/v1/txn" {
					// Another writer got in first: the check-and-set fails.
					return http.StatusConflict, `{"Results":null,"Errors":[{"OpIndex":0,"What":"cas failed"}]}`, nil
				}
				return http.StatusOK, pair("app/k", "7", 11), nil
			})
			err := tc.run()
			if !errors.Is(err, iqkvs.ErrConflict) {
				t.Fatalf("a loop that lost every race returned %v, want ErrConflict", err)
			}
			if op := opError(t, err); op.Operation != tc.op || op.Kind != iqkvs.KindConflict {
				t.Errorf("the conflict is %v %v", op.Operation, op.Kind)
			}
			txns := 0
			for _, r := range a.seen() {
				if r.URL.Path == "/v1/txn" {
					txns++
				}
			}
			if txns != 3 {
				t.Errorf("the loop tried %d check-and-sets, want CASAttempts, 3", txns)
			}
		})
	}
}

// A transaction the agent rolls back, or answers with fewer results than it
// was sent, is a failure of every item it carried, not a success.
func TestShortTransactionsFail(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t)

	a.set(func(*http.Request) (int, string, http.Header) {
		return http.StatusOK, `{"Results":[],"Errors":null}`, nil
	})
	if _, err := s.GetMany(t.Context(), []string{"a", "b"}, nil); opError(t, err).Operation != iqkvs.OpGetMany {
		t.Errorf("a transaction answered with no results returned %v", err)
	}

	a.set(func(*http.Request) (int, string, http.Header) {
		return http.StatusConflict, `{"Results":null,"Errors":[{"OpIndex":0,"What":"rolled back"}]}`, nil
	})
	err := s.SetMany(t.Context(), []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
	var be *iqkvs.BatchError
	if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{0, 1}) || be.Partial {
		t.Fatalf("a rolled-back batch returned %v", err)
	}
	// A transaction the agent rolled back wrote nothing.
	if op := opError(t, be.Err); op.Operation != iqkvs.OpSetMany || op.Ambiguous {
		t.Errorf("a rolled-back batch write is %v, ambiguous %v", op.Operation, op.Ambiguous)
	}
	if err := s.AtomicDeleteMany(t.Context(), []string{"a"}); opError(t, err).Operation != iqkvs.OpDeleteMany {
		t.Errorf("a rolled-back atomic delete returned %v", err)
	}
	if ok, err := s.Create(t.Context(), "a", []byte("1"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a Create the agent's check-and-set refused returned %v, %v; want false and no error", ok, err)
	}
}

// Without a leader-routed read the store says reads may be stale; a name and
// the prefix label the implementation.
func TestDescriptorFollowsTheConfiguration(t *testing.T) {
	a := newFakeAgent(t)
	d := a.open(t, func(c *consul.Config) { c.Name = "edge" }).Descriptor()
	if d.Consistency != iqkvs.Eventual {
		t.Errorf("a store without Consistent describes its reads as %v", d.Consistency)
	}
	if d.Implementation != "edge: consul (app/)" {
		t.Errorf("the implementation is %q", d.Implementation)
	}
	if !strings.Contains(strings.Join(d.Notes, "\n"), "stale") {
		t.Errorf("the notes do not say reads may be stale: %q", d.Notes)
	}
	if c := a.open(t, func(c *consul.Config) { c.Consistent = true }).Descriptor(); c.Consistency != iqkvs.Linearizable {
		t.Errorf("a store with Consistent describes its reads as %v", c.Consistency)
	}
}

// A watch's arguments are checked before any request: a key the store would
// refuse and a version to resume from, which Consul cannot resume from.
func TestWatchRefusesBeforeAnyRequest(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t)
	a.set(nil)
	for name, tc := range map[string]struct {
		o    iqkvs.WatchOptions
		want error
	}{
		"BadKey":      {iqkvs.WatchOptions{Keys: []string{"a//b"}}, iqkvs.ErrInvalidKey},
		"FromVersion": {iqkvs.WatchOptions{FromVersion: iqkvs.Version{Driver: "consul", Token: make([]byte, 8)}}, iqkvs.ErrUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			// A watch that got past its checks would query the agent until
			// its context ended, so a deadline turns that into a failure
			// rather than a hang.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			n := 0
			for _, err := range s.Watch(ctx, tc.o) {
				n++
				if !errors.Is(err, tc.want) {
					t.Errorf("the watch reported %v, want %v", err, tc.want)
				}
			}
			if n != 1 {
				t.Errorf("the watch yielded %d times, want its one refusal", n)
			}
		})
	}
	if len(a.seen()) != 0 {
		t.Errorf("a refused watch sent %d requests", len(a.seen()))
	}
}

// A watch whose blocking query is refused ends with that refusal; one whose
// agent's index went backwards starts its next query from zero, as Consul's
// guidance for a restored server says; and several keys changed in one
// answer are reported in index order.
func TestWatchFollowsTheAgentsIndex(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t)
	listing := func(index, pairs string) (int, string, http.Header) {
		return http.StatusOK, pairs, http.Header{"X-Consul-Index": {index}}
	}
	var mu sync.Mutex
	step := 0
	a.set(func(r *http.Request) (int, string, http.Header) {
		mu.Lock()
		defer mu.Unlock()
		step++
		switch step {
		case 1:
			return listing("100", `[]`)
		case 2:
			// The server was restored: its index is behind the one seen.
			return listing("50", `[{"Key":"app/b","Value":"Yg==","ModifyIndex":40},{"Key":"app/a","Value":"YQ==","ModifyIndex":30}]`)
		default:
			return http.StatusForbidden, "refused, and the key was " + secretKey, nil
		}
	})
	var events []iqkvs.Event
	var final error
	for ev, err := range s.Watch(t.Context(), iqkvs.WatchOptions{WithValues: true}) {
		if err != nil {
			final = err
			break
		}
		events = append(events, ev)
	}
	keys := make([]string, 0, len(events))
	puts := 0
	for _, ev := range events {
		keys = append(keys, ev.Key)
		if ev.Type == iqkvs.EventPut {
			puts++
		}
	}
	if len(events) != 2 || puts != 2 || !slices.Equal(keys, []string{"a", "b"}) || string(events[0].Value) != "a" {
		var first []byte
		if len(events) > 0 {
			first = events[0].Value
		}
		t.Errorf("the watch reported %d puts in %s, the first with a value of %s; want puts of a then b, in index order",
			puts, listDiff(keys, []string{"a", "b"}), valueDiff(first, []byte("a")))
	}
	if op := opError(t, final); op.Operation != iqkvs.OpWatch || op.Kind != iqkvs.KindInvalid {
		t.Errorf("a refused blocking query ended the watch with %v", final)
	}
	if strings.Contains(final.Error(), secretKey) {
		t.Errorf("the agent's message reached the %d-byte error text of a refused watch", len(final.Error()))
	}
	seen := a.seen()
	indexes := make([]string, 0, len(seen))
	for _, r := range seen {
		indexes = append(indexes, r.URL.Query().Get("index"))
	}
	if want := []string{"", "100", ""}; !slices.Equal(indexes, want) {
		t.Errorf("the watch's queries waited on indexes %q, want %q", indexes, want)
	}
}

// Every option a connection string carries, in its user information, host,
// path and query, reaches the configuration, and a value not of the option's
// type is refused.
func TestConnectionStringOptions(t *testing.T) {
	const token = "a-token-for-the-test"
	u, err := dsn.Parse("consul://:" + token + "@agent:8500/app?dc=dc2&https=true&consistent=true" +
		"&watchwait=5s&casattempts=9&name=edge")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := consul.ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Address != "agent:8500" || cfg.Prefix != "/app" || cfg.Datacenter != "dc2" {
		t.Errorf("the string read as address %q, prefix %q, datacenter %q", cfg.Address, cfg.Prefix, cfg.Datacenter)
	}
	if cfg.Token != token {
		t.Errorf("the string's token did not reach the configuration (%d bytes of %d)", len(cfg.Token), len(token))
	}
	if !cfg.HTTPS || !cfg.Consistent || cfg.WatchWait != 5*time.Second || cfg.CASAttempts != 9 || cfg.Name != "edge" {
		t.Errorf("the string read as https %v, consistent %v, watchwait %v, casattempts %d, name %q",
			cfg.HTTPS, cfg.Consistent, cfg.WatchWait, cfg.CASAttempts, cfg.Name)
	}
	for _, bad := range []string{"https=perhaps", "consistent=perhaps", "watchwait=soon", "casattempts=many", "casattempts=10001"} {
		u, err := dsn.Parse("consul://agent:8500/app?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := consul.ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v, want ErrInvalidArgument", bad, err)
		}
		if st, err := consul.OpenDSN(t.Context(), u); err == nil {
			_ = iqkvs.Close(st)
			t.Errorf("OpenDSN opened a store from %s", bad)
		}
	}
	if _, err := consul.OpenDSN(t.Context(), dsn.URL{Scheme: "consul"}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a connection string naming no agent returned %v", err)
	}
}

// A connection string opens a store through a registry, and the store it
// opens talks to the agent it names.
func TestRegisteredSchemeOpensAStore(t *testing.T) {
	a := newFakeAgent(t)
	r := dsn.NewRegistry()
	if err := consul.Register(r); err != nil {
		t.Fatal(err)
	}
	st, err := r.Open(t.Context(), "consul://"+strings.TrimPrefix(a.srv.URL, "http://")+"/app")
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	a.set(func(r *http.Request) (int, string, http.Header) { return http.StatusOK, pair("app/k", "v", 3), nil })
	if v, found, err := st.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a store from the registry read %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
	if got := a.seen(); len(got) != 1 || got[0].URL.Path != "/v1/kv/app/k" {
		t.Errorf("the read sent %d requests, the first for the key's path %v", len(got), len(got) > 0 && got[0].URL.Path == "/v1/kv/app/k")
	}
}

// Open with a logger says so; New opens the same store; the escape hatches
// return the client; an expiry is refused as unsupported; and a closed store
// refuses Ping as closed.
func TestLifecycleAndEscapeHatches(t *testing.T) {
	a := newFakeAgent(t)
	var buf bytes.Buffer
	ms, err := consul.New(t.Context(), consul.Config{
		Address: strings.TrimPrefix(a.srv.URL, "http://"), Prefix: "app",
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	s := ms.(*consul.Store)
	if !strings.Contains(buf.String(), "opened a consul store") {
		t.Errorf("Open logged %q", buf.String())
	}
	if s.Client() == nil {
		t.Fatal("Client returned nil")
	}
	if c, ok := s.Unwrap().(*api.Client); !ok || c != s.Client() {
		t.Errorf("Unwrap returned %T, not the store's client", s.Unwrap())
	}
	if _, err := s.Create(t.Context(), "k", []byte("v"), iqkvs.WriteOptions{TTL: time.Minute}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a write with an expiry returned %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Ping(t.Context()); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Ping after Close returned %v", err)
	}
}

// An unscoped store refuses to delete everything by an empty prefix, as it
// refuses Clear, before any request.
func TestUnscopedDeletePrefixIsRefused(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t, func(c *consul.Config) { c.Prefix = "" })
	a.set(nil)
	if err := s.DeletePrefix(t.Context(), ""); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("an unscoped DeletePrefix of everything returned %v", err)
	}
	if len(a.seen()) != 0 {
		t.Errorf("the refusal sent %d requests", len(a.seen()))
	}
}

// A reverse scan comes back in descending key order, and an iterator carries
// each entry's version and can be closed early.
func TestReverseScanAndIterator(t *testing.T) {
	a := newFakeAgent(t)
	s := a.open(t)
	a.set(func(r *http.Request) (int, string, http.Header) {
		if r.URL.Query().Has("keys") {
			return http.StatusOK, `["app/a","app/b","app/c"]`, nil
		}
		return http.StatusOK, `[{"Key":"app/a","Value":"MQ==","ModifyIndex":5},{"Key":"app/b","Value":"Mg==","ModifyIndex":6},{"Key":"app/c","Value":"Mw==","ModifyIndex":7}]`, nil
	})
	var keys []string
	for e, err := range s.Scan(t.Context(), iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, e.Key)
	}
	if !slices.Equal(keys, []string{"c", "b", "a"}) {
		t.Errorf("a reverse scan returned %s", listDiff(keys, []string{"c", "b", "a"}))
	}
	it, err := s.NewIterator(t.Context(), iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(t.Context()); !next || it.Key() != "a" || it.Version().IsZero() {
		t.Fatalf("the iterator advanced %v to the first key %v, with a zero version %v", next, it.Key() == "a", it.Version().IsZero())
	}
	if err := it.Close(); err != nil {
		t.Errorf("Close returned %v", err)
	}
	if it.Next(t.Context()) || it.Err() != nil {
		t.Errorf("a closed iterator advanced or reported %v", it.Err())
	}
}

// TestClosingAWatchingStoreEndsItsWatches holds a running watch to the rule
// that an operation on a closed store is refused.
//
// A watch is a loop of blocking queries, each of which the agent holds until
// the prefix changes or WatchWait has passed. One that outlived Close would
// keep the connection its query holds, and dial another for every query after
// it, for as long as its context lived. So Close ends every watch with
// ErrClosed, and interrupts the query in flight rather than waiting for the
// agent to answer it: WatchWait here is far longer than the test waits, and
// nothing writes after Close, so a watch that ended in time was interrupted.
// Two watches run at once, whose queries overlap, beside reads that leave
// connections idle in the pool, and once the watches have ended the process
// holds no more descriptors than it did before the store was opened.
func TestClosingAWatchingStoreEndsItsWatches(t *testing.T) {
	addr := agent(t)
	prefix := fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1))

	// The writer's client keeps no connection between calls, so that the
	// descriptors counted below are the watched store's alone.
	ac := api.DefaultNonPooledConfig()
	ac.Address = addr
	lent, err := api.NewClient(ac)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	writer, err := consul.Open(t.Context(), consul.Config{Client: lent, Prefix: prefix, Consistent: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = writer.Clear(context.Background())
		_ = writer.Close()
	})

	before, counted := settledDescriptors()
	s, err := consul.Open(t.Context(), consul.Config{Address: addr, Prefix: prefix, WatchWait: 5 * time.Minute})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// The watches' context is the test's, which is not cancelled until the
	// test has returned: while it runs, only Close can end them.
	const watches = 2
	var wg sync.WaitGroup
	started := make([]chan struct{}, watches)
	ended := make([]error, watches)
	for i := range watches {
		started[i] = make(chan struct{})
		wg.Go(func() {
			var once sync.Once
			ended[i] = errors.New("the watch ended without an error")
			for _, err := range s.Watch(t.Context(), iqkvs.WatchOptions{}) {
				if err != nil {
					ended[i] = err
					return
				}
				once.Do(func() { close(started[i]) })
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	// A write made before a watch's first listing is part of that listing and
	// no event, so the writer writes until every watch has reported one.
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; ; i++ {
		if err := writer.Set(t.Context(), "k", fmt.Appendf(nil, "v%d", i)); err != nil {
			t.Fatalf("Set: %v", err)
		}
		if running(started, 200*time.Millisecond) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the watches reported no event for ten seconds of writes")
		}
	}
	// Each watch asks its next blocking query as soon as its event is taken.
	time.Sleep(100 * time.Millisecond)
	// Reads made while the watches' queries hold their connections dial
	// connections of their own, which they leave idle in the pool.
	var reads sync.WaitGroup
	for range 4 {
		reads.Go(func() {
			if _, _, err := s.Get(t.Context(), "k"); err != nil {
				t.Errorf("Get: %v", err)
			}
		})
	}
	reads.Wait()
	// Created before Close and iterated after it.
	late := s.Watch(t.Context(), iqkvs.WatchOptions{})

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a watch outlived the store it came from")
	}
	for i, err := range ended {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("watch %d ended with %v, not ErrClosed", i, err)
		}
	}

	for name, seq := range map[string]iter.Seq2[iqkvs.Event, error]{
		"a watch made before Close and started after it": late,
		"a watch made after Close":                       s.Watch(t.Context(), iqkvs.WatchOptions{}),
	} {
		first := make(chan error, 1)
		go func() {
			for _, err := range seq {
				first <- err
				return
			}
			first <- errors.New("the watch ended without an error")
		}()
		select {
		case err := <-first:
			if !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("%s reported %v, not ErrClosed", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s did not end", name)
		}
	}

	if !counted {
		t.Log("this platform publishes no descriptor count, so what the store left open is not counted")
		return
	}
	after := before
	for range 200 {
		if after, _ = descriptors(); after <= before {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after > before {
		t.Errorf("the closed store left %d descriptors open", after-before)
	}
}

// running reports whether every watch has reported an event within wait.
func running(started []chan struct{}, wait time.Duration) bool {
	timeout := time.After(wait)
	for _, ch := range started {
		select {
		case <-ch:
		case <-timeout:
			return false
		}
	}
	return true
}

// settledDescriptors is the least count descriptors reads over 200
// milliseconds. A client that keeps no connection between calls closes a
// call's connection on a goroutine of its own, which can still be running
// after the call has returned, so a single count taken just after a call can
// include that connection, and a baseline taken that way would let a store
// that left one descriptor open pass.
func settledDescriptors() (int, bool) {
	least, counted := descriptors()
	if !counted {
		return 0, false
	}
	for range 40 {
		time.Sleep(5 * time.Millisecond)
		if n, _ := descriptors(); n < least {
			least = n
		}
	}
	return least, true
}

// descriptors counts the descriptors this process holds, where the platform
// publishes them.
func descriptors() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
