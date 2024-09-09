package apilab

// criterion 19: the shape of a batch read.
//
// (a) a caller-supplied destination slice; (b) a returned map; (c) a callback
// per result. The question is what the shape costs a caller who reads a
// hundred keys in a loop, which is what a batch is for.

// BatchResult is one entry of a batch read.
type BatchResult struct {
	Key   string
	Value []byte
	Found bool
}

// BatchDst fills a caller-supplied slice, which the caller can reuse.
//
// The slice is returned as well as filled, so that a caller who passed nil
// gets one and a caller who passed a reused one keeps their capacity.
func (f *Fixture) BatchDst(keys []string, dst []BatchResult) []BatchResult {
	out := dst[:0]
	for _, key := range keys {
		v, ok := f.load(key)
		out = append(out, BatchResult{Key: key, Value: clone(v), Found: ok})
	}
	return out
}

// BatchMap returns a map of the keys that were found.
//
// It reads well and allocates a map, its buckets and its keys on every call,
// and it loses the distinction between a key that was absent and a key that
// was not asked for.
func (f *Fixture) BatchMap(keys []string) map[string][]byte {
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		if v, ok := f.load(key); ok {
			out[key] = clone(v)
		}
	}
	return out
}

// BatchCallback hands each result to a function.
//
// It allocates nothing and composes badly: a caller who wants the results in a
// slice writes the append themselves, and a caller who wants to stop early
// needs the callback to return a boolean, at which point it is an iterator
// with extra steps.
func (f *Fixture) BatchCallback(keys []string, fn func(key string, value []byte, found bool)) {
	for _, key := range keys {
		v, ok := f.load(key)
		fn(key, clone(v), ok)
	}
}

func clone(v []byte) []byte {
	if v == nil {
		return nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out
}
