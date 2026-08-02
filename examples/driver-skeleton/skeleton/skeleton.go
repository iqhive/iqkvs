package skeleton

import (
	"context"
	"fmt"
	"sync"

	"github.com/iqhive/iqkvs"
)

// driverName is what the descriptor, the errors and the mapping document call
// this driver. A real driver's name is the scheme of its connection string.
const driverName = "skeleton"

// maxValueBytes is the largest value the store accepts unless Config says
// otherwise. A real driver publishes its backend's own limit.
const maxValueBytes = 1 << 20

// Config configures a store.
type Config struct {
	// MaxValueBytes is the largest value the store accepts. Zero selects one
	// mebibyte.
	MaxValueBytes int
}

// Validate reports whether the configuration can work, without doing anything
// else. Open calls it first, so an invalid configuration is refused before any
// input or output a real driver would do.
func (c Config) Validate() error {
	if c.MaxValueBytes < 0 {
		return fmt.Errorf("%w: skeleton: MaxValueBytes is %d", iqkvs.ErrInvalidArgument, c.MaxValueBytes)
	}
	return nil
}

// Store is the skeleton driver's store.
type Store struct {
	desc iqkvs.Descriptor
	max  int

	mu     sync.RWMutex
	data   map[string][]byte
	closed bool
}

// Open returns a store, or an error and no store.
//
// A real driver dials its backend here and runs one bounded health check, and
// it opens what exists rather than creating anything a caller did not ask
// for.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, &iqkvs.OpError{Operation: iqkvs.OpOpen, Driver: driverName, Kind: iqkvs.KindInvalid, Err: err}
	}
	if err := ctx.Err(); err != nil {
		return nil, &iqkvs.OpError{Operation: iqkvs.OpOpen, Driver: driverName, Kind: iqkvs.KindTimeout, Err: err}
	}
	limit := cfg.MaxValueBytes
	if limit == 0 {
		limit = maxValueBytes
	}
	s := &Store{max: limit, data: map[string][]byte{}}
	s.desc = descriptor(limit)
	return s, nil
}

// descriptor says what the store does, once. A real driver fills in what it
// probed at Open and marks Probed; nothing here depends on a server.
func descriptor(limit int) iqkvs.Descriptor {
	caps := iqkvs.CapExists | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey
	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: "a Go map behind a read-write mutex",
		Profile:        iqkvs.ProfileVolatileKV,
		Capabilities:   caps,
		Support:        support,
		Probed:         true,
		Retention:      iqkvs.NoEviction,
		Durability:     iqkvs.Volatile,
		Consistency:    iqkvs.ProcessLinearizable,
		Atomicity:      iqkvs.SingleKey,
		Ordering:       iqkvs.Unordered,
		Expiration:     iqkvs.ExpirationUnsupported,
		Watch:          iqkvs.WatchDescriptor{Tier: iqkvs.WatchUnsupported},
		Limits:         iqkvs.Limits{MaxValueBytes: limit},
	}
}

// Descriptor returns the store's description. It does no input or output and
// never changes.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Get returns a copy of the value, or (nil, false, nil) for a miss.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false, s.closedErr(iqkvs.OpGet)
	}
	v, ok := s.data[key]
	if !ok {
		return nil, false, nil
	}
	// The caller owns what it is given, so it gets a copy; a real driver's
	// client usually hands back a fresh slice already.
	return append([]byte{}, v...), true, nil
}

// Set stores a copy of value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.check(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if len(value) > s.max {
		return &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: driverName, Kind: iqkvs.KindInvalid,
			Err: fmt.Errorf("%w: the value is %d bytes and the limit is %d", iqkvs.ErrValueTooLarge, len(value), s.max),
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.closedErr(iqkvs.OpSet)
	}
	// The caller may reuse its slice the moment Set returns.
	s.data[key] = append([]byte{}, value...)
	return nil
}

// Delete removes key. Deleting a key that is not there succeeds.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.closedErr(iqkvs.OpDelete)
	}
	delete(s.data, key)
	return nil
}

// Exists reports whether key is present, without copying its value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false, s.closedErr(iqkvs.OpExists)
	}
	_, ok := s.data[key]
	return ok, nil
}

// Close releases the store. It is idempotent and safe to call concurrently,
// and every operation after it returns [iqkvs.ErrClosed]. A real driver closes
// the clients it created here, and only those.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.data = nil
	return nil
}

// check is what every operation does before touching the backend: honour the
// context, so that a cancelled call never runs. The error wraps the context's,
// so errors.Is finds context.Canceled or context.DeadlineExceeded.
func (s *Store) check(ctx context.Context, op iqkvs.Operation) error {
	if err := ctx.Err(); err != nil {
		return &iqkvs.OpError{Operation: op, Driver: driverName, Kind: iqkvs.KindTimeout, Err: err}
	}
	return nil
}

func (s *Store) closedErr(op iqkvs.Operation) error {
	return &iqkvs.OpError{Operation: op, Driver: driverName, Kind: iqkvs.KindClosed, Err: iqkvs.ErrClosed}
}
