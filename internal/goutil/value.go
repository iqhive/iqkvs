package goutil

// New allocates an independently owned copy of a value.
func New[T any](value T) *T { return &value }
