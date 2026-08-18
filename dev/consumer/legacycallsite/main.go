// Command iqkvs-consumer-legacycallsite is the acceptance criteria item 20's first half, as
// a program rather than as a sentence.
//
// The claim is that an incumbent caller can migrate its memory and Redis use
// through the legacy adapter in one line. callsite.go is that caller, written
// against the incumbent's GenericKVStore and against apierror's 404 miss test,
// and nothing in it is edited. The one line is in openStore below, and the
// line it replaces is in the comment above it.
//
// It is built with the workspace disabled, like the memory-only consumer
// beside it, so what it proves is what a consumer outside this repository
// would get. Its module graph is larger than that one's by construction — it
// is itself, the root and legacy — and consumer.expect records that rather
// than letting the check assert the wrong number.
//
// It is a fixture and not a release artifact.
package main

import (
	"fmt"
	"os"

	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// openStore is the migration, and it is this function.
//
// Before, on the incumbent:
//
//	return iqkvs.NewKVSMemory()
//
// After:
func openStore() sessionStore {
	return legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithMissError(notFound))
}

// The Redis half is the same shape and the same one line. The incumbent's
//
//	return iqkvs.NewKVSRedis(os.Getenv("REDIS_LOCATION"))
//
// becomes, with the location converted by legacy.ParseRedisLocation and the
// store opened by driver/redis:
//
//	l, err := legacy.ParseRedisLocation(os.Getenv("REDIS_LOCATION"))
//	...
//	return legacy.Adapt(store, legacy.WithMissError(notFound))
//
// It is not built here because it would need a Redis server and a dependency
// on driver/redis, and what this module exists to check is the size of the
// diff at the call site, which is the same either way. The Redis arm runs in
// the integration suite instead.

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("iqkvs legacy call-site consumer built and ran successfully")
}

// run exercises the call site, so that "it compiles" is not the whole of the
// claim. Every assertion here is the incumbent's own behaviour.
func run() error {
	kvs := openStore()

	// A miss, through apierror's test rather than through anything this
	// repository defines. This is the assertion the whole module is for: if
	// the miss error were one is404 does not recognise, the call site would
	// have to change and the migration would not be one line.
	{
		_, found, err := loadSession(kvs, "absent")
		if err != nil {
			return fmt.Errorf("a miss was an error: %w", err)
		}
		{
			if found {
				return fmt.Errorf("a key nobody wrote was found")
			}
		}
	}

	if err := saveSession(kvs, "42", "ada", 3600); err != nil {
		return err
	}
	value, found, err := loadSession(kvs, "42")
	if err != nil {
		return err
	}
	if !found || value != "ada" {
		return fmt.Errorf("read back %q, found=%v", value, found)
	}

	// The incumbent's counter semantics: an ordinary value saved as decimal
	// text is a counter.
	if err := kvs.StorageSave("visits:42", []byte("41")); err != nil {
		return err
	}
	n, err := countVisit(kvs, "42")
	if err != nil {
		return err
	}
	if n != 42 {
		return fmt.Errorf("the counter is %d, and the incumbent's would be 42", n)
	}

	keys, err := listSessions(kvs)
	if err != nil {
		return err
	}
	if len(keys) != 1 || keys[0] != "session:42" {
		return fmt.Errorf("the prefix scan returned %v", keys)
	}

	if !kvs.Ready() {
		return fmt.Errorf("%s, and the incumbent's memory store was always ready", describe(kvs))
	}
	return nil
}
