package nats_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs/driver/nats"
)

// embedded is one JetStream server for the package, started in this process.
type embedded struct {
	srv     *server.Server
	dir     string
	conn    *natsgo.Conn
	js      jetstream.JetStream
	buckets atomic.Int64
}

var (
	shared     *embedded
	sharedOnce sync.Once
	sharedErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if shared != nil {
		shared.conn.Close()
		shared.srv.Shutdown()
		shared.srv.WaitForShutdown()
		_ = os.RemoveAll(shared.dir)
	}
	os.Exit(code)
}

func server_(t testing.TB) *embedded {
	t.Helper()
	sharedOnce.Do(func() { shared, sharedErr = start() })
	if sharedErr != nil {
		t.Fatalf("starting nats-server: %v", sharedErr)
	}
	return shared
}

func start() (*embedded, error) {
	dir, err := os.MkdirTemp("", "iqkvs-nats-")
	if err != nil {
		return nil, err
	}
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true,
	})
	if err != nil {
		return nil, err
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		return nil, errors.New("the server did not become ready")
	}
	conn, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		srv.Shutdown()
		return nil, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err
	}
	return &embedded{srv: srv, dir: dir, conn: conn, js: js}, nil
}

// bucket creates a bucket for one test. The default keeps sixteen messages
// per key, so a resumed watch has history to replay, and places delete
// markers, which is what lets a bucket with history expire a key.
func (e *embedded) bucket(t testing.TB, adjust ...func(*jetstream.KeyValueConfig)) string {
	t.Helper()
	name := fmt.Sprintf("b%d", e.buckets.Add(1))
	cfg := jetstream.KeyValueConfig{Bucket: name, History: 16, Storage: jetstream.MemoryStorage, LimitMarkerTTL: time.Minute}
	for _, fn := range adjust {
		fn(&cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := e.js.CreateKeyValue(ctx, cfg); err != nil {
		t.Fatalf("creating bucket: %v", err)
	}
	t.Cleanup(func() { _ = e.js.DeleteKeyValue(context.Background(), name) })
	return name
}

// config is a configuration for a bucket on the embedded server, with keys
// encoded, which is the configuration the conformance suite's own keys fit.
func (e *embedded) config(bucket string) nats.Config {
	return nats.Config{Servers: []string{e.srv.Addr().String()}, Bucket: bucket, KeyEncoding: nats.KeyEncodingBase64URL}
}

// open returns a store over a fresh bucket, closed when the test ends.
func open(t testing.TB, adjust ...func(*jetstream.KeyValueConfig)) *nats.Store {
	t.Helper()
	e := server_(t)
	s, err := nats.Open(context.Background(), e.config(e.bucket(t, adjust...)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
