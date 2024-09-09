package apilab

import (
	"strconv"
	"strings"
	"sync"
)

// Fixture is the shared internals every prototype sits on.
//
// It is deliberately the dullest possible store. If one prototype were faster
// because its internals were better, the comparison would be measuring the
// internals, which is the mistake this whole package exists to avoid.
type Fixture struct {
	mu sync.RWMutex
	m  map[string][]byte
}

// NewFixture returns a fixture populated with n keys of the given value size.
func NewFixture(n, keyLen, valueLen int) *Fixture {
	f := &Fixture{m: make(map[string][]byte, n)}
	value := make([]byte, valueLen)
	for i := range value {
		value[i] = byte('a' + i%26)
	}
	for i := range n {
		f.m[Key(i, keyLen)] = value
	}
	return f
}

// Key renders key number i padded to n bytes.
func Key(i, n int) string {
	s := "k" + strconv.Itoa(i)
	if len(s) >= n {
		return s[:max(n, 1)]
	}
	return s + strings.Repeat("x", n-len(s))
}

// load returns the stored slice without copying it. Every prototype starts
// here and differs only in what it does next, which is the point.
func (f *Fixture) load(key string) ([]byte, bool) {
	f.mu.RLock()
	v, ok := f.m[key]
	f.mu.RUnlock()
	return v, ok
}

// Store writes a value. It is exported because the write-shape prototypes and
// their tests are in the test package.
func (f *Fixture) Store(key string, value []byte) {
	f.mu.Lock()
	f.m[key] = value
	f.mu.Unlock()
}

// Remove deletes a key.
func (f *Fixture) Remove(key string) {
	f.mu.Lock()
	delete(f.m, key)
	f.mu.Unlock()
}

// Len returns the number of entries.
func (f *Fixture) Len() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.m)
}
