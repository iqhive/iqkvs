package apilab

// criterion 18: the read shape, and what a caller pays for the value they get back.
//
// The library's contract is that a returned value belongs to the caller, which
// means a copy unless the shape offers a way out. These are the ways out, and
// the benchmark measures what each saves.

// ReadCopy returns a fresh copy of the value. This is the safe default: the
// caller may keep it, modify it, and outlive the store.
func (f *Fixture) ReadCopy(key string) ([]byte, bool) {
	v, ok := f.load(key)
	if !ok {
		return nil, false
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, true
}

// ReadAppend appends the value to a buffer the caller owns and reuses.
//
// It is the shape that removes the allocation without removing the guarantee:
// the caller still owns every byte they can see, and a loop over a million
// keys allocates once rather than a million times.
func (f *Fixture) ReadAppend(key string, dst []byte) ([]byte, bool) {
	v, ok := f.load(key)
	if !ok {
		return dst, false
	}
	return append(dst, v...), true
}

// ReadString returns the value as a string.
//
// A string is immutable, so handing one out is safe without a copy of the
// caller's own; the conversion still copies here because the underlying bytes
// are not immutable. What it buys is that the caller cannot accidentally
// retain a mutable view.
func (f *Fixture) ReadString(key string) (string, bool) {
	v, ok := f.load(key)
	if !ok {
		return "", false
	}
	return string(v), true
}

// ReadView lends the value to a function for the duration of the call.
//
// It removes the copy entirely, and it is the shape with the retention hazard:
// a caller who keeps the slice past the call has a window onto memory the
// store may reuse. That hazard is why it is an opt-in interface with a
// documented warning rather than the default.
func (f *Fixture) ReadView(key string, fn func([]byte)) bool {
	f.mu.RLock()
	v, ok := f.m[key]
	if ok {
		fn(v)
	}
	f.mu.RUnlock()
	return ok
}
