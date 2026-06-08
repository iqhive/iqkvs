package sqlite

import "context"

// Get returns the value stored under key, if it is present and has not
// lapsed. A found empty value is an empty slice, never nil.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.core.Get(ctx, key)
}

// Set stores value under key with no expiry, clearing any earlier one. A
// key that had lapsed is written as a new key: a fresh version and a
// revision that starts again at one.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.core.Set(ctx, key, value)
}

// Delete removes key. Deleting an absent key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.core.Delete(ctx, key)
}
