package kvtest

// transformingBytes is a codec over bytes that changes them and can be undone,
// which is what makes a second typed nesting possible at all.
//
// The transform is its own inverse and adds no length, which keeps it out of
// the way of the limits the suite checks: what is being decided here is what
// the wrapper drops, not what a particular encoding costs.
type transformingBytes struct{}

// Encode appends the value with every byte inverted.
func (transformingBytes) Encode(dst, v []byte) ([]byte, error) {
	for _, b := range v {
		dst = append(dst, ^b)
	}
	return dst, nil
}

// Decode returns the value with every byte inverted again, in a slice of its
// own, because a codec must not retain what it is given.
func (transformingBytes) Decode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	for i, b := range src {
		out[i] = ^b
	}
	return out, nil
}
