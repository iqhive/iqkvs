package nats_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"log/slog"
	"math/big"
	"net"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// The suite runs over encoded keys: its own keys include ones a subject cannot
// carry, such as "a:b", so a store with raw keys refuses them by design. The
// raw configuration's refusals are TestKeyRulesAreEnforcedBeforeAnyIO's.
func TestConformance(t *testing.T) {
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) })
}

// realExpiriesVar opts in to the suite's expiry cases, which wait for real
// minute-long expiries because this store's clock is the server's.
const realExpiriesVar = "IQKVS_NATS_REAL_EXPIRIES"

func TestConformanceWithRealExpiries(t *testing.T) {
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases, which wait for real minute-long expiries", realExpiriesVar)
	}
	contract := kvtest.ContractOf(iqkvs.Inspect(open(t)))
	contract.MaxTTLWait = 70 * time.Second
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) }, kvtest.WithContract(contract))
}

// The expiry cases at a second's scale, which is what runs in every build: a
// key given a second is gone within a few, touching one moves its expiry,
// persisting one removes it, and an increment keeps the expiry the counter
// was created with rather than refreshing it. The bucket keeps one message
// per key, the configuration whose shortest expiry is a second; one that
// keeps history has the delete-marker TTL as its floor, which
// TestAHistoryBucketRaisesShortExpiries holds the descriptor to.
func TestExpiriesAtTheServer(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for real expiries")
	}
	s := open(t, func(c *jetstream.KeyValueConfig) { c.History = 1 })
	ctx := t.Context()
	gone := func(key string) bool {
		t.Helper()
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			switch _, found, err := s.Get(ctx, key); {
			case err != nil:
				t.Fatal(err)
			default:
				if !found {
					return true
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		return false
	}

	if err := s.SetTTL(ctx, "short", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if info, err := s.Expiration(ctx, "short"); err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining > time.Second {
		t.Errorf("a one-second key reports %+v, %v", info, err)
	}
	if err := s.SetTTL(ctx, "persisted", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if found, err := s.Persist(ctx, "persisted"); err != nil || !found {
		t.Fatalf("Persist: %v, %v", found, err)
	}
	if _, err := s.Increment(ctx, "counter", 1, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "counter", 1, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "touched", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if found, err := s.Touch(ctx, "touched", time.Hour); err != nil || !found {
		t.Fatalf("Touch: %v, %v", found, err)
	}

	if !gone("short") {
		t.Error("a key given a second was still there six seconds later")
	}
	if !gone("counter") {
		t.Error("a later increment refreshed the counter's expiry")
	}
	for _, key := range []string{"persisted", "touched"} {
		if _, found, err := s.Get(ctx, key); err != nil || !found {
			t.Errorf("%s expired: %v, %v", key, found, err)
		}
	}
	if info, err := s.Expiration(ctx, "persisted"); err != nil || info.State != iqkvs.ExpirationPersistent {
		t.Errorf("a persisted key reports %+v, %v", info, err)
	}
}

// A bucket that cannot expire a key is a configuration a deployment can have,
// and the store over it offers no expiry rather than one that would uncover
// an older value.
func TestConformanceWithoutExpiry(t *testing.T) {
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *jetstream.KeyValueConfig) { c.History = 5; c.LimitMarkerTTL = 0 })
	})
}

func TestConformanceNested(t *testing.T) {
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix": func(s iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(s, "nested", namespace.Options{Separator: "."})
		},
		"Emulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store {
			return emulate.Wrap(namespace.Prefix(s, "nested", namespace.Options{Separator: "."}))
		},
		"Faulty":  func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
		"Timeout": func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t)) })
		})
	}
}

// A key the bucket cannot hold is refused before anything is sent, which is
// the driver report's seventh item for a store with restricted keys: a closed
// connection proves nothing was attempted.
func TestKeyRulesAreEnforcedBeforeAnyIO(t *testing.T) {
	e := server_(t)
	cfg := e.config(e.bucket(t))
	cfg.KeyEncoding = nats.KeyEncodingRaw
	s, err := nats.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.Conn().Close()
	for _, key := range []string{"", "has space", "a..b", ".lead", "trail.", "wild*", "wild>", "bin\x00ary", "ü"} {
		if err := s.Set(t.Context(), key, []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Set(%q) returned %v, want ErrInvalidKey", key, err)
		}
		if _, _, err := s.Get(t.Context(), key); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Get(%q) returned %v, want ErrInvalidKey", key, err)
		}
	}
}

// Open creates nothing.
func TestOpenCreatesNothing(t *testing.T) {
	e := server_(t)
	if _, err := nats.Open(t.Context(), e.config("never_created")); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening a missing bucket returned %v, want ErrInvalidArgument", err)
	}
	if _, err := e.js.KeyValue(t.Context(), "never_created"); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Errorf("Open created the bucket: %v", err)
	}
}

// A lent connection is the caller's, and Close leaves it open.
func TestALentConnectionSurvivesClose(t *testing.T) {
	e := server_(t)
	cfg := nats.Config{Conn: e.conn, Bucket: e.bucket(t)}
	s, err := nats.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if e.conn.IsClosed() {
		t.Error("closing the store closed a connection it was lent")
	}
}

// The descriptor follows the bucket: per-key expiry only where an expired
// value cannot uncover the one before it.
func TestExpiryFollowsTheBucket(t *testing.T) {
	for name, tc := range map[string]struct {
		adjust func(*jetstream.KeyValueConfig)
		ttl    bool
	}{
		"history of one, no markers": {func(c *jetstream.KeyValueConfig) { c.History = 1; c.LimitMarkerTTL = 0 }, false},
		"markers":                    {func(c *jetstream.KeyValueConfig) { c.History = 1 }, true},
		"history without markers":    {func(c *jetstream.KeyValueConfig) { c.History = 3; c.LimitMarkerTTL = 0 }, false},
		"history with markers":       {func(c *jetstream.KeyValueConfig) { c.History = 3 }, true},
	} {
		t.Run(name, func(t *testing.T) {
			d := open(t, tc.adjust).Descriptor()
			if got := d.Capabilities.Has(iqkvs.CapTTL); got != tc.ttl {
				t.Errorf("CapTTL is %v, want %v", got, tc.ttl)
			}
		})
	}
}

// The server raises a TTL shorter than the delete-marker TTL on a bucket that
// keeps history, and the descriptor and the expiry this store reports say
// what the server does rather than what was asked.
func TestAHistoryBucketRaisesShortExpiries(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) { c.History = 4; c.LimitMarkerTTL = 30 * time.Second })
	if got := s.Descriptor().TTL.Min; got != 30*time.Second {
		t.Errorf("TTL.Min is %v, want the marker TTL", got)
	}
	if err := s.SetTTL(t.Context(), "k", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	info, err := s.Expiration(t.Context(), "k")
	if err != nil || info.Remaining < 29*time.Second {
		t.Errorf("a one-second key on this bucket reports %+v, %v; the server keeps it thirty", info, err)
	}
}

// A resumption from a revision the bucket no longer holds says so.
func TestResumingPastTheRetainedHistory(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) { c.History = 1 })
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	first, _, err := s.GetVersioned(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := s.Set(ctx, "a", []byte("again")); err != nil {
			t.Fatal(err)
		}
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for ev, err := range s.Watch(wctx, iqkvs.WatchOptions{FromVersion: first.Version}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type != iqkvs.EventResyncRequired || !ev.Compacted {
			t.Errorf("the first event of a resumption past the history is %v", ev.Type)
		}
		return
	}
}

func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

func opError(t *testing.T, err error) *iqkvs.OpError {
	t.Helper()
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("got %v, not an OpError", err)
	}
	return op
}

// firstErr runs a sequence and returns the first error it yields.
func firstErr[T any](seq func(func(T, error) bool)) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// reduced is the end of the text of a refusal reduced to its status and
// error codes: nothing of the server's description follows the codes.
var reduced = regexp.MustCompile(`: nats: the server answered 404, error code [0-9]+$`)

// A bucket deleted under an open store is reported by every operation, as
// what the server said: a publish no stream received was stored nowhere, so
// it is unavailable and not ambiguous, and a listing or a watch of a stream
// that is gone is refused as a request that cannot succeed, as Ping's is,
// with the server's refusal reduced to its status and error codes in the
// error text.
func TestADeletedBucketIsReportedByEveryOperation(t *testing.T) {
	e := server_(t)
	bucket := e.bucket(t)
	s, err := nats.Open(t.Context(), e.config(bucket))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := e.js.DeleteKeyValue(ctx, bucket); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		op    iqkvs.Operation
		kind  iqkvs.ErrorKind
		retry iqkvs.RetryClass
		run   func() error
	}{
		{"Get", iqkvs.OpGet, iqkvs.KindNotAvailable, iqkvs.RetryBackoff, func() error { _, _, err := s.Get(ctx, "k"); return err }},
		{"Set", iqkvs.OpSet, iqkvs.KindNotAvailable, iqkvs.RetryBackoff, func() error { return s.Set(ctx, "k", []byte("v")) }},
		{"Delete", iqkvs.OpDelete, iqkvs.KindNotAvailable, iqkvs.RetryBackoff, func() error { return s.Delete(ctx, "k") }},
		{"Ping", iqkvs.OpPing, iqkvs.KindInvalid, iqkvs.RetryNever, func() error { return s.Ping(ctx) }},
		{"Scan", iqkvs.OpScan, iqkvs.KindInvalid, iqkvs.RetryNever, func() error {
			return firstErr(s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}))
		}},
		{"Keys", iqkvs.OpScan, iqkvs.KindInvalid, iqkvs.RetryNever, func() error {
			return firstErr(s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
		}},
		{"Watch", iqkvs.OpWatch, iqkvs.KindInvalid, iqkvs.RetryNever, func() error {
			return firstErr(s.Watch(ctx, iqkvs.WatchOptions{}))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run()
			op := opError(t, err)
			if op.Operation != tc.op || op.Kind != tc.kind || op.Retry != tc.retry || op.Ambiguous {
				t.Errorf("%s of a deleted bucket is %v, %v, %v, ambiguous %v; want %v, %v, %v, not ambiguous",
					tc.name, op.Operation, op.Kind, op.Retry, op.Ambiguous, tc.op, tc.kind, tc.retry)
			}
			// The server's description of a refusal can quote the subject,
			// and so the key; only its status code and JetStream error code
			// reach the error text, and they end it.
			if tc.kind == iqkvs.KindInvalid && !reduced.MatchString(err.Error()) {
				t.Errorf("%s did not reduce the server's refusal to its codes (%d bytes of text)", tc.name, len(err.Error()))
			}
		})
	}
}

// A connection the caller lent and then closed is reported as unavailable,
// by Open and by every operation of a store already open.
func TestAClosedLentConnectionIsUnavailable(t *testing.T) {
	e := server_(t)
	bucket := e.bucket(t)
	conn, err := natsgo.Connect(e.srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	s, err := nats.Open(t.Context(), nats.Config{Conn: conn, Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	conn.Close()
	ctx := t.Context()
	for name, run := range map[string]func() error{
		"Get":  func() error { _, _, err := s.Get(ctx, "k"); return err },
		"Set":  func() error { return s.Set(ctx, "k", []byte("v")) },
		"Ping": func() error { return s.Ping(ctx) },
		"Scan": func() error { return firstErr(s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true})) },
	} {
		if op := opError(t, run()); op.Kind != iqkvs.KindNotAvailable {
			t.Errorf("%s over a closed connection is %v, want unavailable", name, op.Kind)
		}
	}
	_, err = nats.Open(ctx, nats.Config{Conn: conn, Bucket: bucket})
	if op := opError(t, err); op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindNotAvailable {
		t.Errorf("Open over a closed connection returned %v", err)
	}
}

// A server nobody answers at fails Open as unavailable, and may be retried.
func TestOpenReportsAnUnreachableServer(t *testing.T) {
	_, err := nats.Open(t.Context(), nats.Config{
		Servers: []string{"nats://127.0.0.1:1"}, Bucket: "b", ConnectTimeout: 200 * time.Millisecond,
	})
	op := opError(t, err)
	if op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindNotAvailable || op.Retry != iqkvs.RetryBackoff {
		t.Errorf("Open against no server returned %v, %v, %v", op.Operation, op.Kind, op.Retry)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := nats.Open(ctx, nats.Config{Servers: []string{"127.0.0.1:1"}, Bucket: "b"}); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}
}

// Every bound Validate states is enforced.
func TestValidateRefusesEachBound(t *testing.T) {
	base := nats.Config{Servers: []string{"127.0.0.1:4222"}, Bucket: "b"}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, adjust := range map[string]func(*nats.Config){
		"NoServer":          func(c *nats.Config) { c.Servers = nil },
		"BadBucket":         func(c *nats.Config) { c.Bucket = "a.b" },
		"NegativeTimeout":   func(c *nats.Config) { c.ConnectTimeout = -time.Second },
		"NegativeAttempts":  func(c *nats.Config) { c.CASAttempts = -1 },
		"TooManyAttempts":   func(c *nats.Config) { c.CASAttempts = 10001 },
		"UnknownEncoding":   func(c *nats.Config) { c.KeyEncoding = "hex" },
		"EmptyServer":       func(c *nats.Config) { c.Servers = []string{""} },
		"ServerWithA,Comma": func(c *nats.Config) { c.Servers = []string{"a:1,b:2"} },
	} {
		cfg := base
		adjust(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Validate returned %v", name, err)
		}
	}
}

// A connection string's options reach the store: the name labels the
// connection the server sees and the descriptor, and a server named with a
// scheme is dialled as it is written.
func TestConnectionStringsReachTheServer(t *testing.T) {
	e := server_(t)
	bucket := e.bucket(t)
	r := dsn.NewRegistry()
	if err := nats.Register(r); err != nil {
		t.Fatal(err)
	}
	st, err := r.Open(t.Context(), "nats://"+e.srv.Addr().String()+"/"+bucket+"?name=iqkvs-probe&connecttimeout=3s&keys=base64url")
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	s := st.(*nats.Store)
	if got := s.Descriptor().Implementation; got != "iqkvs-probe: nats ("+bucket+")" {
		t.Errorf("the implementation is %q", got)
	}
	conns, err := e.srv.Connz(&server.ConnzOptions{})
	if err != nil {
		t.Fatal(err)
	}
	named := false
	for _, c := range conns.Conns {
		named = named || c.Name == "iqkvs-probe"
	}
	if !named {
		t.Error("the server sees no connection named by the connection string")
	}

	schemed, err := nats.Open(t.Context(), nats.Config{Servers: []string{e.srv.ClientURL()}, Bucket: bucket, Username: "u", Password: "p"})
	if err != nil {
		t.Fatalf("a server named with its scheme was not dialled: %v", err)
	}
	_ = schemed.Close()

	for _, bad := range []string{"connecttimeout=soon", "casattempts=many", "keys=hex"} {
		u, err := dsn.Parse("nats://127.0.0.1:4222/b?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
		if st, err := nats.OpenDSN(t.Context(), u); err == nil {
			_ = iqkvs.Close(st)
			t.Errorf("OpenDSN opened a store from %s", bad)
		}
	}
}

// The bucket's limits reach the descriptor and the checks made before a
// write: a message size limit narrows the largest value, a file bucket with
// one replica is not synced on every write, and a bucket with an age limit
// may lose keys nobody deleted.
func TestBucketLimitsReachTheDescriptor(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) {
		c.MaxValueSize = 4096
		c.Storage = jetstream.FileStorage
		c.TTL = time.Hour
	})
	d := s.Descriptor()
	if d.Limits.MaxValueBytes != 4096-1024 {
		t.Errorf("the largest value is %d, want the bucket's limit less the headers' allowance", d.Limits.MaxValueBytes)
	}
	if d.Durability != iqkvs.OSBuffered || d.Retention != iqkvs.RetentionBackendConfigured {
		t.Errorf("a single-replica file bucket with an age limit is %v, %v", d.Durability, d.Retention)
	}
	notes := strings.Join(d.Notes, "\n")
	for _, want := range []string{"synced on the server's interval", "may remove keys nobody deleted"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not say %q", want)
		}
	}
	if err := s.Set(t.Context(), "k", make([]byte, 4096-1024+1)); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("a value over the bucket's limit returned %v", err)
	}
	if err := s.Set(t.Context(), "k", make([]byte, 4096-1024)); err != nil {
		t.Errorf("a value at the limit returned %v", err)
	}
}

// A bucket that cannot expire a key refuses every operation that would give
// one an expiry or report it, before anything is sent.
func TestABucketWithoutExpiryRefusesExpiries(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) { c.LimitMarkerTTL = 0 })
	ctx := t.Context()
	if err := s.SetTTL(ctx, "k", []byte("v"), time.Minute); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("SetTTL returned %v", err)
	}
	if _, err := s.Persist(ctx, "k"); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Persist returned %v", err)
	}
	if _, err := s.Expiration(ctx, "k"); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Expiration returned %v", err)
	}
	if _, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{TTL: time.Minute}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Create with an expiry returned %v", err)
	}
	if _, found, _ := s.Get(ctx, "k"); found {
		t.Error("a refused write wrote")
	}
}

// An expiry another client wrote as a number of seconds is read as one.
func TestAnExpiryInSecondsIsRead(t *testing.T) {
	e := server_(t)
	bucket := e.bucket(t, func(c *jetstream.KeyValueConfig) { c.History = 1 })
	cfg := e.config(bucket)
	cfg.KeyEncoding = nats.KeyEncodingRaw
	s, err := nats.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	msg := natsgo.NewMsg("$KV." + bucket + ".k")
	msg.Data = []byte("v")
	msg.Header.Set(jetstream.MsgTTLHeader, "30")
	if _, err := e.js.PublishMsg(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	info, err := s.Expiration(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled || info.Remaining <= 25*time.Second || info.Remaining > 30*time.Second {
		t.Errorf("a key written with a thirty-second expiry reports %+v", info)
	}
}

// An empty value is a value: Get returns it as present and not nil, and a
// watch with values reports it the same way.
func TestAnEmptyValueIsPresent(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.Set(ctx, "before", []byte("x")); err != nil {
		t.Fatal(err)
	}
	before, _, err := s.GetVersioned(ctx, "before")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte{}); err != nil {
		t.Fatal(err)
	}
	v, found, err := s.Get(ctx, "k")
	if err != nil || !found || v == nil || len(v) != 0 {
		t.Errorf("Get of an empty value returned %d bytes, nil %v, found %v, %v", len(v), v == nil, found, err)
	}
	// A watch resumed after the first write replays the second. The watch
	// ends quietly when the context does, so an event that never came is
	// caught here rather than read as a pass.
	replayed := false
	for ev, err := range s.Watch(ctx, iqkvs.WatchOptions{WithValues: true, FromVersion: before.Version}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type != iqkvs.EventPut || ev.Key != "k" || ev.Value == nil || len(ev.Value) != 0 {
			t.Errorf("the watch reported %s of the key written %v, with %d bytes, nil %v", ev.Type, ev.Key == "k", len(ev.Value), ev.Value == nil)
		}
		replayed = true
		break
	}
	if !replayed {
		t.Error("the resumed watch ended without replaying the empty value")
	}
}

// A watch's arguments are checked before it subscribes, and a resumption
// from a revision after which the bucket has dropped a superseded message
// says where its history has a hole.
func TestWatchArgumentsAndHoles(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) { c.History = 1 })
	ctx := t.Context()
	if err := firstErr(s.Watch(ctx, iqkvs.WatchOptions{Keys: []string{""}})); !errors.Is(err, iqkvs.ErrInvalidKey) {
		t.Errorf("a watch of an empty key returned %v", err)
	}
	foreign := iqkvs.Version{Driver: "etcd", Token: []byte{1}}
	if err := firstErr(s.Watch(ctx, iqkvs.WatchOptions{FromVersion: foreign})); !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a watch from another driver's version returned %v", err)
	}

	// a is the first message and stays; b's first message is superseded and
	// dropped, which leaves a hole after a.
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	a, _, err := s.GetVersioned(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "b", []byte("1")); err != nil {
		t.Fatal(err)
	}
	hole, _, err := s.GetVersioned(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	reported := false
	for ev, err := range s.Watch(wctx, iqkvs.WatchOptions{FromVersion: a.Version}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type != iqkvs.EventResyncRequired || !ev.Compacted || !ev.Version.Equal(hole.Version) {
			t.Errorf("a resumption across a dropped message began with %v at %v, want a resync at %v", ev.Type, ev.Version, hole.Version)
		}
		reported = true
		break
	}
	if !reported {
		t.Error("a resumption across a dropped message ended without reporting the hole")
	}
}

// A consumer that stops early stops the enumeration, and an iterator carries
// each entry's value and version and can be closed early.
func TestEnumerationsStopEarly(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
		break
	}
	if n != 1 {
		t.Errorf("a key enumeration stopped after one ran %d times", n)
	}
	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(ctx); !next || string(it.Value()) != "v-"+it.Key() || it.Version().IsZero() {
		t.Fatalf("the iterator advanced %v to an entry whose value is its key's %v, with a zero version %v",
			next, string(it.Value()) == "v-"+it.Key(), it.Version().IsZero())
	}
	if err := it.Close(); err != nil || it.Next(ctx) || it.Err() != nil {
		t.Errorf("an iterator closed early returned %v, advanced, or reported %v", err, it.Err())
	}
}

// Open and Close say so in the log, New opens the same store, and the
// escape hatches return the bucket.
func TestLifecycleAndEscapeHatches(t *testing.T) {
	e := server_(t)
	var buf bytes.Buffer
	cfg := e.config(e.bucket(t))
	cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	ms, err := nats.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := ms.(*nats.Store)
	if kv, ok := s.Unwrap().(jetstream.KeyValue); !ok || kv != s.KeyValue() || kv.Bucket() != cfg.Bucket {
		t.Errorf("Unwrap returned %T, not the store's bucket", s.Unwrap())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Ping(t.Context()); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Ping after Close returned %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "opened a nats store") || !strings.Contains(out, "closed a nats store") ||
		!strings.Contains(out, "bucket="+cfg.Bucket) {
		t.Errorf("the log does not say the store opened and closed:\n%s", out)
	}
}

// TestTransportSecurity decides that this driver can secure its connection,
// that a secured connection is verified unless the one field named for what it
// costs says otherwise, and that a store which did not ask for transport
// security does not quietly get an unverified one.
//
// It needs a server speaking TLS rather than a container, and one in this
// process takes one: the certificate below is generated here and handed to it,
// so the stores opened against it differ only in what they are told to trust.
func TestTransportSecurity(t *testing.T) {
	srv, authority, bucket := startTLSServer(t)
	base := func() nats.Config {
		return nats.Config{
			Servers:        []string{srv.Addr().String()},
			Bucket:         bucket,
			ConnectTimeout: 3 * time.Second,
			KeyEncoding:    nats.KeyEncodingBase64URL,
		}
	}

	t.Run("VerificationOnRefusesAnUntrustedCertificate", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true}
		store, err := nats.Open(t.Context(), cfg)
		if err == nil {
			_ = store.Close()
			t.Fatal("a store with verification on opened against a certificate no authority on this machine signed")
		}
		t.Logf("the refusal an operator sees: %v", err)
	})

	t.Run("TheNamedAuthorityIsTrusted", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true, RootCAPEM: authority}
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store told which authority signed the certificate did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if !store.Conn().TLSRequired() {
			t.Error("the server this test started requires TLS and the connection does not report it")
		}
		if _, err := store.Conn().TLSConnectionState(); err != nil {
			t.Errorf("the connection is not a TLS connection: %v", err)
		}
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the verified connection: %v", err)
		}
	})

	t.Run("TheInsecureModeIsTheOnlyOptOut", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true, InsecureSkipVerify: true}
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store that skips verification did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the unverified connection: %v", err)
		}
		// The startup record is where an operator finds out, so it says so.
		for _, want := range []string{"tls=true", "insecure_skip_verify=true"} {
			if !strings.Contains(logged.String(), want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		if !strings.Contains(store.String(), "InsecureSkipVerify: true") {
			t.Error("the store's rendering does not say verification is off")
		}
	})

	t.Run("NoTLSConfigurationDoesNotMeanAnUnverifiedOne", func(t *testing.T) {
		// The server requires TLS, and the client library switches a
		// connection that did not ask for it to TLS rather than failing. What
		// matters is what it switches to, which is a verified connection, so a
		// store that said nothing about transport security is refused by a
		// certificate nobody vouches for rather than accepting it.
		store, err := nats.Open(t.Context(), base())
		if err == nil {
			_ = store.Close()
			t.Fatal("a store that asked for no transport security opened over an unverified connection")
		}
	})

	t.Run("ATLSServerAddressTurnsTransportSecurityOn", func(t *testing.T) {
		// A server written as tls://host:port is how the client library is
		// told to secure the whole pool, and it did so before this driver had
		// a TLS configuration. It still does, and Config.TLS now configures
		// what it secures it with.
		cfg := base()
		cfg.Servers = []string{"tls://" + srv.Addr().String()}
		cfg.TLS = nats.TLS{RootCAPEM: authority}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a tls:// server with an authority to trust was refused: %v", err)
		}
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a tls:// server with the authority that signed it did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if rendered := store.String(); !strings.Contains(rendered, "Enabled: true") {
			t.Error("a store secured by a tls:// address does not say transport security is on")
		}
	})

	t.Run("TheSecureSchemeTurnsItOn", func(t *testing.T) {
		u, err := dsn.Parse(nats.SchemeTLS + "://" + srv.Addr().String() + "/" + bucket + "?keys=base64url")
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.TLS.Enabled {
			t.Fatalf("the %s scheme did not turn transport security on", nats.SchemeTLS)
		}
		cfg.TLS.RootCAPEM = authority
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store from the secure scheme did not open: %v", err)
		}
		_ = store.Close()
	})
}

// TestTransportSecurityRefusals holds Validate to the configurations that
// cannot mean what they say, before anything is dialled.
func TestTransportSecurityRefusals(t *testing.T) {
	base := nats.Config{Servers: []string{"nats.example:4222"}, Bucket: "b"}
	for name, adjust := range map[string]func(*nats.Config){
		"MaterialWithoutTransportSecurity": func(c *nats.Config) { c.TLS = nats.TLS{ServerName: "nats.example"} },
		"VerificationOffWithoutTransportSecurity": func(c *nats.Config) {
			c.TLS = nats.TLS{InsecureSkipVerify: true}
		},
		"AProtocolVersionNoConfigurationMakesSafe": func(c *nats.Config) {
			c.TLS = nats.TLS{Enabled: true, MinVersion: tls.VersionTLS10}
		},
		"TransportSecurityBesideALentConnection": func(c *nats.Config) {
			c.Conn = &natsgo.Conn{}
			c.TLS = nats.TLS{Enabled: true}
		},
	} {
		cfg := base
		adjust(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Validate returned %v", name, err)
		}
	}

	cfg := base
	cfg.TLS = nats.TLS{Enabled: true, RootCAFile: "testdata/there-is-no-such-file.pem"}
	if _, err := nats.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an authority file that cannot be read returned %v", err)
	}

	for scheme, want := range map[string]bool{nats.Scheme: false, nats.SchemeTLS: true} {
		u, err := dsn.Parse(scheme + "://nats.example:4222/b")
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatalf("%s: %v", scheme, err)
		}
		if cfg.TLS.Enabled != want {
			t.Errorf("the %s scheme set TLS.Enabled to %v", scheme, cfg.TLS.Enabled)
		}
	}
	u, err := dsn.Parse("tls://nats.example:4222/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nats.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a scheme this driver does not answer to returned %v", err)
	}
}

// startTLSServer starts a JetStream server that requires TLS, with a bucket on
// it, and returns the server and the authority that signed its certificate.
//
// The certificate is its own authority, which is what a self-signed certificate
// is, so a store told to trust it verifies and one told nothing does not.
func startTLSServer(tb testing.TB) (*server.Server, []byte, string) {
	tb.Helper()
	certPEM, keyPEM := selfSignedCertificate(tb)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		tb.Fatalf("loading the certificate: %v", err)
	}
	dir := tb.TempDir()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true,
		TLS: true, TLSTimeout: 2,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		tb.Fatalf("configuring a server that requires TLS: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		tb.Fatal("the server that requires TLS did not become ready")
	}
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	conn, err := natsgo.Connect("tls://"+srv.Addr().String(),
		natsgo.Secure(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	if err != nil {
		tb.Fatalf("connecting to create a bucket: %v", err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const bucket = "secured"
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, Storage: jetstream.MemoryStorage}); err != nil {
		tb.Fatalf("creating the bucket: %v", err)
	}
	return srv, certPEM, bucket
}

// selfSignedCertificate builds a certificate for the loopback address, valid
// for an hour, which is longer than any test run and short enough that a copy
// left behind is worth nothing.
func selfSignedCertificate(tb testing.TB) (certPEM, keyPEM []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs nats test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		tb.Fatalf("signing the certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		tb.Fatalf("encoding the key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}
