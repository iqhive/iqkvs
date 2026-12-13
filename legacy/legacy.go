package legacy

import (
	"errors"
	"fmt"

	"github.com/iqhive/iqkvs"
)

// GenericKVStore is the incumbent's interface, redeclared so that this module
// depends on nothing. The method set, the parameter names and the order are
// the incumbent's, from its interface.go, because a structural match is exact
// or it is nothing.
//
// The comments are the incumbent's too, including the one on StorageIncr that
// says a missing or empty value is treated as zero.
type GenericKVStore interface {
	StorageLoad(key string) ([]byte, error)               // load a key's value
	StorageSave(key string, value []byte) error           // save a key with value
	StorageExpire(key string, seconds int) error          // expire a key after given number of seconds
	StorageExists(key string) (bool, error)               // check to see is a key exists
	StoragePrefixScan(keyprefix string) ([]string, error) // scans all key, and finds key with a prefix of keyprefix
	StorageDelete(key string) error                       // delete a key
	StorageIncr(key string) (int, error)                  // increment the value of the key, if it is numerical (if key does not exist, or value is empty, assume zero)
	StorageDecr(key string) (int, error)                  // decrement the value of the key, if it is numerical (if key does not exist, or value is empty, assume zero)
	Ready() bool                                          // return true if the backend is ready
}

// ErrNotFound is what [Adapt] returns from StorageLoad for a key that is not
// there, unless the caller chose otherwise.
//
// It is not what the incumbent returned and it cannot be. The incumbent's
// callers test a miss with apierror.Is404Error, which is GetErrorCode(err) ==
// 404, and GetErrorCode reaches 404 only through apierror's own ErrObjectNotFound,
// an *apierror.APIError found by errors.As, or a gRPC status; everything else
// is 500. No error this module can construct without importing apierror is a
// 404 at that call site. [WithMissError] is how an application that already
// imports apierror supplies one; [WithRedisMissSemantics] is how a call site
// migrating off KVSRedis, which returned (nil, nil) for a miss, keeps the test
// it already has.
//
// It wraps [iqkvs.ErrNotFound] so that a call site already migrated to
// errors.Is(err, iqkvs.ErrNotFound) recognises it.
var ErrNotFound = fmt.Errorf("iqkvs/legacy: object not found: %w", iqkvs.ErrNotFound)

// ErrNotReady is what an adapted store returns once Ready reports false, which
// is the incumbent's own shape: every incumbent method begins by testing
// Ready and refusing.
var ErrNotReady = errors.New("iqkvs/legacy: store is not ready")

// ErrNoHost is what [ParseRedisLocation] returns for a location that names no
// host, such as "", ":6379" or "/password". The incumbent handed such an address to its
// dialler, and Go's dialler reads an empty host as this machine, so an unset
// environment variable reached whatever Redis was listening locally.
//
// Its text names nothing from the location, because what is left of a
// location with no host can be its password. It wraps
// [iqkvs.ErrInvalidArgument].
var ErrNoHost = fmt.Errorf("iqkvs/legacy: Redis location names no host: %w", iqkvs.ErrInvalidArgument)
