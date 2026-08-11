package legacy_test

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// This file reimplements the incumbent's memory backend so that the adapter can
// be compared with something other than itself.
//
// It has to exist and it has to be derived the hard way. The real incumbent
// needs apierror, iqlog, go-cache, redigo and the Bigtable client, two of them
// private modules CI cannot fetch, so it cannot be the other arm of a
// differential test here. A reimplementation written by reading the adapter
// would agree with the adapter about everything and prove nothing, so every
// behaviour below is derived from the incumbent's own source and carries the
// file and line it was read from. A reviewer checks the citations, not the
// agreement.
//
// The sources are the incumbent's own files:
//
//	storage_memory.go   KVSMemory, over github.com/patrickmn/go-cache v2.1.0
//	interface.go        GenericKVStore
//
// and, where a behaviour belongs to the cache rather than to the incumbent,
// github.com/patrickmn/go-cache@v2.1.0 cache.go.

// apiError stands in for *apierror.APIError.
//
// Only one thing about it matters to this repository: the method set that
// decides a miss. apierror.Is404Error is GetErrorCode(err) == 404, and
// GetErrorCode reads the ErrorCode field that *APIError also exposes through
// StatusHTTP() int (apierror/v3 apierror.go:583). legacy.IsIncumbentMiss looks
// for that method and nothing else, so this type exercises the real link.
type apiError struct {
	code    int
	field   string
	message string
}

func (e *apiError) Error() string { return fmt.Sprintf("%s: %s (%d)", e.field, e.message, e.code) }

// StatusHTTP returns the HTTP status code for the error, as
// apierror/v3 apierror.go:583 does, including its zero-means-500 rule.
func (e *apiError) StatusHTTP() int {
	if e == nil || e.code == 0 {
		return 500
	}
	return e.code
}

func newAPIError(code int, field, message string) error {
	return &apiError{code: code, field: field, message: message}
}

// incumbentItem is go-cache's Item: the stored value and an expiry.
//
// go-cache holds the expiry as Unix nanoseconds where zero means none
// (cache.go:20 and :57-64). This holds a time and a flag instead, which encodes
// the same two states without inheriting the one artefact of that
// representation: a deadline before 1970 has a negative UnixNano, which
// go-cache's "greater than zero" test reads as no expiry at all. The
// conformance suite runs a clock set before the epoch on purpose, and failing
// there would be a fact about go-cache's integer encoding rather than about
// anything this repository or the incumbent's own callers can observe.
type incumbentItem struct {
	object    any
	expires   time.Time
	hasExpiry bool
}

// incumbentMemory reimplements KVSMemory over a reimplementation of the parts
// of go-cache it uses.
//
// The clock is injectable because the conformance suite needs to move time and
// go-cache reads time.Now directly; nothing else about it differs.
type incumbentMemory struct {
	mu    sync.Mutex
	items map[string]incumbentItem
	ready bool
	now   func() time.Time
}

func newIncumbentMemory(now func() time.Time) *incumbentMemory {
	if now == nil {
		now = time.Now
	}
	// storage_memory.go:19-24 -- NewKVSMemory sets ready true and builds a
	// cache with no default expiration.
	return &incumbentMemory{items: map[string]incumbentItem{}, ready: true, now: now}
}

// Now returns this store's idea of the time.
//
// go-cache reads time.Now directly and has no such method. This one has it
// because the conformance suite needs to move time, and because legacy.Import
// asks a store underneath for its clock through exactly this method set: the
// expiries it remembers have to be measured on the clock the store expires on.
func (m *incumbentMemory) Now() time.Time { return m.now() }

// Ready reports whether the store is ready. storage_memory.go:27-32 -- a nil
// receiver is not ready, and otherwise the answer is a field fixed at
// construction.
func (m *incumbentMemory) Ready() bool {
	if m == nil {
		return false
	}
	return m.ready
}

// notReady is the error every incumbent method returns when Ready is false.
// storage_memory.go:37, :46, :62, :76, :87, :101, :125 -- the same call with
// the same three arguments in every method.
func notReady() error { return newAPIError(500, "KVSMemory", "not ready") }

// set is go-cache's Set (cache.go:51-68). A duration at or below zero stores no
// expiry at all, which is the behaviour StorageExpire inherits for a
// non-positive number of seconds.
func (m *incumbentMemory) set(k string, v any, d time.Duration) {
	it := incumbentItem{object: v}
	if d > 0 {
		it.expires, it.hasExpiry = m.now().Add(d), true
	}
	m.items[k] = it
}

// get is go-cache's Get (cache.go:120-137): an item past its expiry is not
// found, and is left in place for the janitor.
func (m *incumbentMemory) get(k string) (any, bool) {
	it, ok := m.items[k]
	if !ok {
		return nil, false
	}
	if it.hasExpiry && m.now().After(it.expires) {
		return nil, false
	}
	return it.object, true
}

// StorageSave stores value with no expiry. storage_memory.go:35-41 -- the
// caller's slice is stored as it is, so a later mutation by the caller changes
// what is stored, and cache.NoExpiration clears any expiry the key had.
func (m *incumbentMemory) StorageSave(keyname string, value []byte) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.set(keyname, value, -1)
	return nil
}

// StorageLoad returns the value. storage_memory.go:44-57 -- a miss is a 404
// carrying "KVSMemory"/"not found", and a stored value that is not a non-nil
// []byte is a 500 saying the type assertion failed, which is what a value
// stored as nil produces on the way back out.
func (m *incumbentMemory) StorageLoad(keyname string) ([]byte, error) {
	if !m.Ready() {
		return nil, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	if !found {
		return nil, newAPIError(404, "KVSMemory", "not found")
	}
	output, ok := value.([]byte)
	if !ok || output == nil {
		return nil, newAPIError(500, "KVSMemory", "type assertion failed")
	}
	return output, nil
}

// StorageExpire sets an expiry on an existing key. storage_memory.go:60-71 --
// an absent key is a 404, and the value is rewritten with the new duration
// rather than touched, so the expiry replaces whatever was there.
func (m *incumbentMemory) StorageExpire(keyname string, seconds int) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	if !found {
		return newAPIError(404, "KVSMemory", "not found")
	}
	m.set(keyname, value, time.Duration(seconds)*time.Second)
	return nil
}

// StorageExists reports whether the key is present. storage_memory.go:74-82 --
// an absent key is (false, nil), not an error, which is the one place the
// incumbent's memory backend reports a miss without a 404.
func (m *incumbentMemory) StorageExists(keyname string) (bool, error) {
	if !m.Ready() {
		return false, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, found := m.get(keyname)
	return found, nil
}

// StorageDelete removes the key. storage_memory.go:85-91 -- deleting a key that
// is not there is not an error.
func (m *incumbentMemory) StorageDelete(keyname string) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, keyname)
	return nil
}

// StorageIncr adds one. storage_memory.go:95-97.
func (m *incumbentMemory) StorageIncr(keyname string) (int, error) {
	return m.storageIncrX(keyname, 1)
}

// StorageDecr subtracts one. storage_memory.go:118-120.
func (m *incumbentMemory) StorageDecr(keyname string) (int, error) {
	return m.storageIncrX(keyname, -1)
}

// storageIncrX is StorageIncrX. storage_memory.go:99-115 -- an absent key
// starts at zero; a present one is decoded with strconv.Atoi after an
// unchecked assertion to []byte, so a value that is not an integer is a 500 and
// a value that is not a []byte is a panic; the result is written back as
// decimal text with no expiry, which is why an ordinary value saved as "12345"
// and a counter are the same thing.
func (m *incumbentMemory) storageIncrX(keyname string, incr int) (int, error) {
	if !m.Ready() {
		return 0, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	intval := 0
	if found && value != nil {
		var err error
		intval, err = strconv.Atoi(string(value.([]byte)))
		if err != nil {
			return 0, newAPIError(500, "KVSMemory", err.Error())
		}
	}
	intval += incr
	m.set(keyname, []byte(strconv.Itoa(intval)), -1)
	return intval, nil
}

// StoragePrefixScan returns the keys with the prefix. storage_memory.go:123-135
// -- a literal prefix over a copy of the whole key space, in map iteration
// order, returning a nil slice when nothing matches.
func (m *incumbentMemory) StoragePrefixScan(keyprefix string) ([]string, error) {
	if !m.Ready() {
		return nil, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var matchedKeys []string
	for key := range m.items {
		if _, live := m.get(key); !live {
			continue
		}
		if strings.HasPrefix(key, keyprefix) {
			matchedKeys = append(matchedKeys, key)
		}
	}
	return matchedKeys, nil
}
