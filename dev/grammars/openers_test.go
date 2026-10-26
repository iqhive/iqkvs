package grammars_test

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/driver/etcd"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/null"
)

// refusedAtOpen is, for every scheme a shipped driver registers, its opener
// and a connection string it parses and then refuses at Open, before anything
// is dialled or created.
//
// Refused at Open rather than at parsing, because that is the path the defect
// was on: a parsing failure returned a nil interface all along, and a driver
// whose Open returns a *Store returned that pointer, nil, inside the
// iqkvs.Store an OpenDSN returns, which is an interface that is not nil. Every
// string here is a negative bound or a name the backend refuses, so that the
// refusal is Validate's and needs no server.
func refusedAtOpen(tb testing.TB) map[string]struct {
	open dsn.Opener
	raw  string
} {
	tb.Helper()
	dir := tb.TempDir()
	type entry = struct {
		open dsn.Opener
		raw  string
	}
	out := map[string]entry{
		"memory":        {memory.OpenDSN, "memory://readmostly?entries=-1"},
		"null":          {null.OpenDSN, "null://somewhere"},
		"file":          {file.OpenDSN, "file://" + dsnPath(filepath.Join(dir, "file")) + "?maxkey=-1"},
		"bbolt":         {bbolt.OpenDSN, "bbolt://" + dsnPath(filepath.Join(dir, "bolt.db")) + "?locktimeout=-1s"},
		"pebble":        {pebble.OpenDSN, "pebble://" + dsnPath(filepath.Join(dir, "pebble")) + "?maxkey=-1"},
		"memcached":     {memcached.OpenDSN, "memcached://127.0.0.1:1?dialtimeout=-1s"},
		"etcd":          {etcd.OpenDSN, "etcd://127.0.0.1:1?dialtimeout=-1s"},
		"nats":          {nats.OpenDSN, "nats://127.0.0.1:1/bucket?connecttimeout=-1s"},
		"consul":        {consul.OpenDSN, "consul://127.0.0.1:1/app?watchwait=-1s"},
		"dynamodb":      {dynamodb.OpenDSN, "dynamodb://eu-west-1/ab"},
		"bigtable":      {bigtable.OpenDSN, "bigtable://project/instance/table?opentimeout=-1s"},
		"firestore":     {firestore.OpenDSN, "firestore://project/(default)/collection?opentimeout=-1s"},
		"sqlite":        {sqlite.OpenDSN, "sqlite://" + dsnPath(filepath.Join(dir, "kv.db")) + "?locktimeout=-1s"},
		"sqlite+memory": {sqlite.OpenDSN, "sqlite+memory://?maxvalue=-1"},
	}
	for _, scheme := range []string{"memcacheds", "etcds", "natss"} {
		e := out[scheme[:len(scheme)-1]]
		e.raw = scheme + e.raw[len(scheme)-1:]
		out[scheme] = e
	}
	for _, scheme := range []string{"redis", "rediss", "redis-sentinel", "rediss-sentinel", "redis-cluster", "rediss-cluster"} {
		path := "/0"
		if scheme == "redis-sentinel" || scheme == "rediss-sentinel" {
			path = "/master"
		}
		if scheme == "redis-cluster" || scheme == "rediss-cluster" {
			path = ""
		}
		out[scheme] = entry{redis.OpenDSN, scheme + "://127.0.0.1:1" + path + "?dialtimeout=-1s"}
		out["goredis/"+scheme] = entry{goredis.OpenDSN, scheme + "://127.0.0.1:1" + path + "?dialtimeout=-1s"}
	}
	return out
}

// localSchemes are the schemes whose connection string names a path on this
// machine, and whose driver refuses a host before it opens anything.
var localSchemes = map[string]bool{"file": true, "bbolt": true, "pebble": true, "sqlite": true}

// dsnPath writes a path on this machine as the path of a connection string:
// with forward slashes, and after the slash that ends the authority.
//
// On Windows a temporary directory begins with its drive, and written straight
// after the scheme's "//" the drive became the host. Each of the three drivers
// refuses a host before Open, with ErrInvalidArgument, so their cases passed
// on Windows without reaching the Open they are about, and localSchemes is
// how the check below now fails them instead.
func dsnPath(path string) string {
	p := filepath.ToSlash(path)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// everyShippedScheme registers every driver this repository ships and returns
// the schemes they answer to, each Redis scheme twice, once per Redis driver,
// because the two cannot share a registry.
func everyShippedScheme(tb testing.TB) []string {
	tb.Helper()
	registry := dsn.NewRegistry()
	for name, register := range map[string]func(*dsn.Registry) error{
		"redis": redis.Register, "memcached": memcached.Register, "etcd": etcd.Register,
		"nats": nats.Register, "consul": consul.Register, "dynamodb": dynamodb.Register,
		"bigtable": bigtable.Register, "bbolt": bbolt.Register, "pebble": pebble.Register,
		"file": file.Register, "firestore": firestore.Register, "sqlite": sqlite.Register,
	} {
		if err := register(registry); err != nil {
			tb.Fatalf("registering %s: %v", name, err)
		}
	}
	registry.MustRegisterGrammar(memory.OpenDSN, memory.DSNGrammar())
	registry.MustRegisterGrammar(null.OpenDSN, null.DSNGrammar())

	redisOnly := dsn.NewRegistry()
	if err := goredis.Register(redisOnly); err != nil {
		tb.Fatalf("registering goredis: %v", err)
	}
	schemes := registry.Schemes()
	for _, scheme := range redisOnly.Schemes() {
		schemes = append(schemes, "goredis/"+scheme)
	}
	return schemes
}

// TestEveryOpenerReturnsNoStoreWithItsError holds every scheme a shipped driver
// registers to one rule: an opener that fails returns a nil iqkvs.Store and
// the error, never a typed nil pointer inside an interface that is not nil.
//
// A caller writes `if store != nil { store.Close() }` on a failure path, and a
// typed nil passes that test and panics in Close. The registry's own Open
// discards whatever its opener returned beside an error, so this calls each
// opener directly, which is what a caller holding one driver does. A scheme
// this table does not name fails, so a driver that joins the repository joins
// this check.
func TestEveryOpenerReturnsNoStoreWithItsError(t *testing.T) {
	table := refusedAtOpen(t)
	for _, scheme := range everyShippedScheme(t) {
		t.Run(scheme, func(t *testing.T) {
			entry, ok := table[scheme]
			if !ok {
				t.Fatalf("the scheme %q is registered and this check names no connection string it refuses at Open", scheme)
			}
			u, err := dsn.Parse(entry.raw)
			if err != nil {
				t.Fatalf("the connection string does not parse: %v", err)
			}
			if localSchemes[scheme] && len(u.Hosts) > 0 {
				t.Fatal("the connection string names a host, which this driver refuses before Open, so this decides nothing")
			}
			store, err := entry.open(t.Context(), u)
			switch {
			case err == nil:
				_ = iqkvs.Close(store)
				t.Fatal("the opener accepted a configuration it should refuse, so this decides nothing")
			case !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("the refusal is not ErrInvalidArgument, so it may not be the configuration this meant to refuse: %v", err)
			}
			if store != nil {
				t.Errorf("the opener returned a %s beside its error, which is not a nil iqkvs.Store (nil pointer inside: %v)",
					reflect.TypeOf(store), isNilPointer(store))
			}
		})
	}
}

// TestTheRegistryReturnsNoStoreWithItsError is the same rule through the
// registry, which is the path dsn.Open and drivers/standard take.
func TestTheRegistryReturnsNoStoreWithItsError(t *testing.T) {
	registry := dsn.NewRegistry()
	for _, register := range []func(*dsn.Registry) error{
		redis.Register, memcached.Register, etcd.Register, nats.Register, consul.Register,
		dynamodb.Register, bigtable.Register, bbolt.Register, pebble.Register, file.Register,
		firestore.Register, sqlite.Register,
	} {
		if err := register(registry); err != nil {
			t.Fatal(err)
		}
	}
	for scheme, entry := range refusedAtOpen(t) {
		if strings.HasPrefix(scheme, "goredis/") || scheme == "memory" || scheme == "null" {
			continue
		}
		store, err := registry.Open(t.Context(), entry.raw)
		if err == nil {
			_ = iqkvs.Close(store)
			t.Errorf("%s: the registry opened a store from a configuration the driver should refuse", scheme)
			continue
		}
		if store != nil {
			t.Errorf("%s: the registry returned a %s beside its error", scheme, reflect.TypeOf(store))
		}
	}
}

// isNilPointer reports whether an interface holds a nil pointer, which is the
// shape of the defect this file is about.
func isNilPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}
