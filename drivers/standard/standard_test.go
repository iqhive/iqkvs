package standard_test

import (
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/drivers/standard"
	"github.com/iqhive/iqkvs/dsn"
)

// TestEveryRemoteSchemeReachesItsDriver decides registration without a backend.
//
// It opens each remote scheme against a port nothing is listening on and reads
// the failure: a scheme nobody registered fails with one sentence, and a scheme
// that is registered fails with the driver's own. The distinction is the whole
// of what this decides, and it needs no server.
func TestEveryRemoteSchemeReachesItsDriver(t *testing.T) {
	ctx := t.Context()
	for scheme, raw := range map[string]string{
		"redis":           "redis://127.0.0.1:1/0?dialtimeout=50ms&healthtimeout=50ms",
		"rediss":          "rediss://127.0.0.1:1/0?dialtimeout=50ms&healthtimeout=50ms",
		"redis-cluster":   "redis-cluster://127.0.0.1:1?dialtimeout=50ms&healthtimeout=50ms",
		"rediss-cluster":  "rediss-cluster://127.0.0.1:1?dialtimeout=50ms&healthtimeout=50ms",
		"redis-sentinel":  "redis-sentinel://127.0.0.1:1/master?dialtimeout=50ms&healthtimeout=50ms",
		"rediss-sentinel": "rediss-sentinel://127.0.0.1:1/master?dialtimeout=50ms&healthtimeout=50ms",
		"memcached":       "memcached://127.0.0.1:1?requesttimeout=50ms&healthtimeout=50ms",
		"memcacheds":      "memcacheds://127.0.0.1:1?requesttimeout=50ms&healthtimeout=50ms",
		"etcd":            "etcd://127.0.0.1:1?healthtimeout=50ms&dialtimeout=50ms",
	} {
		t.Run(scheme, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := contextWithTimeout(ctx, 10*time.Second)
			defer cancel()

			store, err := standard.Open(ctx, raw)
			if err == nil {
				_ = iqkvs.Close(store)
				t.Fatal("a store opened against a port nothing is listening on")
			}
			if strings.Contains(err.Error(), "no driver registered") {
				t.Errorf("the scheme is not in the bundle: %v", err)
			}
		})
	}
}

// TestASchemeTheBundleDoesNotClaimSaysSo is the other half, so that the test
// above is known to be reading the right signal rather than any failure.
func TestASchemeTheBundleDoesNotClaimSaysSo(t *testing.T) {
	for _, raw := range []string{"bigtable://p/i/t", "dynamodb://table", "unregistered://p/(default)/c", "postgres://host/db"} {
		_, err := standard.Open(t.Context(), raw)
		if err == nil {
			t.Errorf("%q opened a store", raw)
			continue
		}
		if !strings.Contains(err.Error(), "no driver registered") {
			t.Errorf("%q failed with %v, so the test beside this one is reading the wrong signal", raw, err)
		}
	}
}

// TestTheStoresThatNeedNoBackendOpenThroughTheBundle is the half of the scheme
// list that needs no port, and it is what lets anything built on this bundle be
// tested at all.
func TestTheStoresThatNeedNoBackendOpenThroughTheBundle(t *testing.T) {
	ctx := t.Context()
	for name, raw := range map[string]string{
		"memory-readmostly": "memory://readmostly?entries=64",
		"memory-balanced":   "memory://balanced?shards=4",
		"null":              "null://",
	} {
		t.Run(name, func(t *testing.T) {
			store, err := standard.Open(ctx, raw)
			if err != nil {
				t.Fatalf("opening %q: %v", raw, err)
			}
			defer func() {
				if err := iqkvs.Close(store); err != nil {
					t.Errorf("closing: %v", err)
				}
			}()
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Errorf("setting: %v", err)
			}
		})
	}
}

// TestTheTwoRedisDriversCannotShareARegistry is the fact this bundle's shape
// follows from, asserted rather than assumed.
//
// They claim the same four schemes, Register refuses a scheme already taken
// because otherwise which one answered would depend on initialisation order,
// and a bundle that filled the shared registry would be picking one of them for
// every program in the process.
func TestTheTwoRedisDriversCannotShareARegistry(t *testing.T) {
	registry := standard.Registry()
	err := registry.RegisterGrammar(goredis.OpenDSN, goredis.DSNGrammar())
	if err == nil {
		t.Fatal("both Redis drivers registered on one registry, so which one answers redis:// is an accident")
	}
	if !strings.Contains(err.Error(), redis.Scheme) {
		t.Errorf("the refusal does not name the scheme: %v", err)
	}
}

// TestTheBundleTouchesTheSharedRegistryNotAtAll is what makes "touches
// [dsn.Default] not at all" a fact rather than an intention.
//
// This test binary imports the bundle and the two Redis drivers. If the
// bundle reached dsn.Default, or if any driver it imports registered itself
// on import, the shared registry would not be empty.
func TestTheBundleTouchesTheSharedRegistryNotAtAll(t *testing.T) {
	if schemes := dsn.Default().Schemes(); len(schemes) != 0 {
		t.Errorf("the shared registry holds %v in a binary whose only imports are the bundle and the "+
			"two Redis drivers, so something registered itself", schemes)
	}
	if standard.Registry() == dsn.Default() {
		t.Error("the bundle hands back the shared registry")
	}
	if first, second := standard.Registry(), standard.Registry(); first == second {
		t.Error("two calls returned one registry, so two parts of a program would edit each other's")
	}
}

// TestEverySchemeResolvesToAGrammar, so that a tool built on this bundle can
// print what a scheme accepts without a table of its own.
func TestEverySchemeResolvesToAGrammar(t *testing.T) {
	registry := standard.Registry()
	schemes := standard.Schemes()
	if len(schemes) == 0 {
		t.Fatal("the bundle claims no scheme")
	}
	for _, scheme := range schemes {
		if _, ok := registry.Grammar(scheme); !ok {
			t.Errorf("the scheme %q has no grammar", scheme)
		}
	}
	// Every scheme section 26's reference grammar names for a driver that
	// exists, so that a driver quietly leaving the bundle is a failure here.
	for _, want := range []string{
		"redis", "rediss", "redis-sentinel", "rediss-sentinel", "redis-cluster", "rediss-cluster",
		"memcached", "memcacheds", "etcd", "etcds", "file", "memory", "null",
	} {
		found := false
		for _, s := range schemes {
			if s == want {
				found = true
			}
		}
		if !found {
			t.Errorf("the bundle does not claim %q, and it claims %v", want, schemes)
		}
	}
}
