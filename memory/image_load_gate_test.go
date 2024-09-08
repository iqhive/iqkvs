package memory_test

import (
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"sync"
	"sync/atomic"
)

// imageLoadGateHasher pauses an image load while its change publication is
// silenced, after removal enumeration and before the batch takes table locks.
// fill0 is absent from the image, so admission never hashes it; only the
// silenced removal batch reaches this gate. The test has no writer until then.
type imageLoadGateHasher struct {
	inner   ihash.Hasher
	armed   atomic.Bool
	reached chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func newImageLoadGateHasher() *imageLoadGateHasher {
	return &imageLoadGateHasher{inner: ihash.NewMaphash(), reached: make(chan struct{}), resume: make(chan struct{})}
}
func (h *imageLoadGateHasher) String(s string) uint64 {
	if s == "fill0" && h.armed.CompareAndSwap(true, false) {
		close(h.reached)
		<-h.resume
	}
	return h.inner.String(s)
}
func (h *imageLoadGateHasher) Bytes(b []byte) uint64 { return h.String(string(b)) }
func (h *imageLoadGateHasher) release()              { h.once.Do(func() { close(h.resume) }) }
