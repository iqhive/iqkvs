package nats_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/dsn"
)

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
// it is unavailable and not ambiguous, and a read, a listing or a watch of a
// stream that is gone is refused as a request that cannot succeed, as Ping's is,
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
		{"Get", iqkvs.OpGet, iqkvs.KindInvalid, iqkvs.RetryNever, func() error { _, _, err := s.Get(ctx, "k"); return err }},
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
//
// One that keeps history is such a bucket even with delete markers. There an
// expired value would give way to the one it replaced, and a touched key to
// its copy from before, which never expires.
func TestABucketWithoutExpiryRefusesExpiries(t *testing.T) {
	for name, adjust := range map[string]func(*jetstream.KeyValueConfig){
		"NoMessageTTLs":      func(c *jetstream.KeyValueConfig) { c.LimitMarkerTTL = 0 },
		"HistoryWithMarkers": func(c *jetstream.KeyValueConfig) { c.History = 4; c.LimitMarkerTTL = time.Second },
	} {
		t.Run(name, func(t *testing.T) { refusesExpiries(t, open(t, adjust)) })
	}
}

func refusesExpiries(t *testing.T, s *nats.Store) {
	t.Helper()
	ctx := t.Context()
	if _, ok := iqkvs.FeaturesOf(s).TTLWriter(); ok {
		t.Error("the store offers a TTLWriter")
	}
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
	if _, err := s.Touch(ctx, "k", time.Minute); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Touch returned %v", err)
	}
	if _, _, err := s.GetAndTouch(ctx, "k", time.Minute); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("GetAndTouch returned %v", err)
	}
	if _, err := s.Increment(ctx, "k", 1, time.Minute); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Increment with an expiry returned %v", err)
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
