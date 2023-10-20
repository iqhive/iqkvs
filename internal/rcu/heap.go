package rcu

import "sync/atomic"

// Heap publishes each generation as a fresh allocation and leaves the
// superseded ones to the garbage collector. It is the other side of decision
// point 19, and it exists so that the comparison is between recycling and not
// recycling rather than between this package and nothing.
//
// It needs no guards, because a reader that holds a payload pointer keeps the
// generation reachable by holding it. Acquire and Release therefore do not
// touch the guard at all, and that absence is exactly what the measurement is
// meant to price: what a ring spends on two read-modify-writes and a store per
// read, a heap spends on an allocation per publication and on the collector's
// share of the marking that follows.
type Heap[T any] struct {
	published atomic.Pointer[Slot[T]]
	alloc     func() *T
}

// NewHeap returns a heap whose payloads are built by alloc, or with new(T) when
// alloc is nil. Unlike a ring it calls alloc once per publication, which is the
// cost under examination.
func NewHeap[T any](alloc func() *T) *Heap[T] {
	h := &Heap[T]{alloc: alloc}
	if h.alloc == nil {
		h.alloc = func() *T { return new(T) }
	}
	return h
}

// TryReserve returns a freshly allocated slot. It never fails, because nothing
// here is fixed in number, and it reports success only so that Heap and Ring
// present the same interface to the table above them.
func (h *Heap[T]) TryReserve() (*Slot[T], bool) {
	s := &Slot[T]{}
	s.value.Store(h.alloc())
	return s, true
}

// Reserve returns a freshly allocated slot. It never waits.
func (h *Heap[T]) Reserve() *Slot[T] {
	s, _ := h.TryReserve()
	return s
}

// Publish installs a slot as the current generation and returns the one it
// superseded, or nil for the first publication.
func (h *Heap[T]) Publish(s *Slot[T]) *Slot[T] { return h.published.Swap(s) }

// Retire drops the writer's last reference to a superseded generation. The
// collector frees it once the readers still walking it have finished, which is
// the reclamation this type is here to represent, so the method itself has
// nothing left to do.
func (h *Heap[T]) Retire(_ *Slot[T]) {}

// Acquire returns the payload of the current generation, or nil if nothing has
// been published. It ignores g: holding the returned pointer is what keeps the
// generation alive, so unlike a ring the returned pointer stays valid for as
// long as the caller keeps it.
func (h *Heap[T]) Acquire(_ *Guard) *T {
	s := h.published.Load()
	if s == nil {
		return nil
	}
	return s.value.Load()
}

// Release does nothing, because Acquire pinned nothing.
func (h *Heap[T]) Release(_ *Guard) {}
