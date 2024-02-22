package memory

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// store is the machinery both engines share.
//
// Everything that is not the table lives here exactly once: argument
// validation, context handling, expiry scheduling, statistics, notifications,
// version tokens and the translation from portable operations into the table's
// single update primitive. A new table therefore inherits all of it, and cannot
// implement any of it subtly differently.
type store struct {
	table engine.Engine
	cfg   Config

	// clock is read only when an entry actually has an expiry, so a store with
	// no expiring entries never consults it.
	clock  clock.Source
	coarse *clock.Coarse

	hub *watchHub

	// instance distinguishes this store's version tokens from another's, so
	// that a token used against the wrong store is rejected rather than
	// misinterpreted.
	instance uint64

	closed atomic.Bool

	// usesExpiry becomes true on the first write that carries an expiry, and
	// never returns to false. It gates two things: whether the read path reads
	// a clock at all, and whether the sweeper goroutine exists. A store that
	// never sets an expiry therefore pays nothing for the feature and starts
	// nothing in the background.
	usesExpiry atomic.Bool

	// sweeper is started on the first write that carries an expiry.
	sweeperOnce sync.Once
	sweeperStop chan struct{}
	sweeperDone chan struct{}

	// Write-side counters. They are written under a table lock or by the
	// sweeper, never by a reader, so they cannot slow the read path down.
	sets, deletes, batches, batchKeys atomic.Uint64
	expired, rejected                 atomic.Uint64
	sweepRuns, sweepReclaimed         atomic.Uint64

	// Read-side counters, written only when statistics are switched on.
	gets, hits, misses atomic.Uint64

	entries atomic.Int64
}

func newStore(table engine.Engine, cfg Config) *store {
	cfg = cfg.defaults()

	// A table that enforces its own bound owns it, and the store's admission
	// gate must stand down. The two cannot both be right: the gate fires first,
	// inside the same shard lock and before the table is ever asked to make
	// room, so a full cache would refuse every new key while a policy sat
	// underneath it with victims to offer and no way to offer them. Measured
	// before this was here: a store configured with a policy and a bound of a
	// thousand returned a capacity error on the thousand-and-first key while
	// reporting a length of nine hundred and seventy-five.
	//
	// Nothing is lost from the caller's view. The limit is still reported in
	// the descriptor, and the table is the only thing here that can keep it by
	// evicting rather than by refusing.
	if table.Traits().MaxEntries > 0 {
		cfg.MaxEntries = 0
	}

	s := &store{
		table:    table,
		cfg:      cfg,
		hub:      newWatchHub(cfg.WatchBuffer),
		instance: rand.Uint64(),
	}

	base := cfg.Clock
	if base == nil {
		base = clock.System{}
	}
	if cfg.Expiration.ClockResolution < 0 {
		s.clock = clock.Precise{Clock: base}
	} else {
		s.coarse = clock.NewCoarse(base, cfg.Expiration.ClockResolution)
		s.clock = s.coarse
	}
	return s
}

// check validates the context and the store's state.
func (s *store) check(ctx context.Context, op iqkvs.Operation) error {
	if ctx == nil {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	}
	if s.closed.Load() {
		return s.err(op, iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	if s.cfg.checkContext() {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) err(op iqkvs.Operation, kind iqkvs.ErrorKind, err error) error {
	retry := iqkvs.RetryNever
	if kind == iqkvs.KindCapacity {
		retry = iqkvs.RetryBackoff
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "memory", Kind: kind, Retry: retry, Err: err,
	}
}

// validate checks a key and value against the configured limits, before any
// work is done.
func (s *store) validate(op iqkvs.Operation, key string, value []byte) error {
	if s.cfg.MaxKeyBytes > 0 && len(key) > s.cfg.MaxKeyBytes {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrKeyTooLarge)
	}
	if s.cfg.MaxValueBytes > 0 && len(value) > s.cfg.MaxValueBytes {
		return s.err(op, iqkvs.KindInvalid, iqkvs.ErrValueTooLarge)
	}
	return nil
}

// admit reports whether a write that would create a new entry is allowed.
func (s *store) admit(op iqkvs.Operation, creating bool) error {
	if !creating || s.cfg.MaxEntries <= 0 {
		return nil
	}
	if s.entries.Load() >= s.cfg.MaxEntries {
		s.rejected.Add(1)
		return s.err(op, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	}
	return nil
}

// --- reads -----------------------------------------------------------------

// Get returns the value stored under key.
//
// The returned bytes are a copy and belong to the caller. Reading without the
// copy is [GetString] or [View], which say so in their names because the saving
// comes with an obligation.
func (s *store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	return []byte(r.Val), true, nil
}

// GetString returns the value as a string, without copying it.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (s *store) GetString(ctx context.Context, key string) (string, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return "", false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return "", false, nil
	}
	return r.Val, true, nil
}

// LoadString is the context-free form of [store.GetString].
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (s *store) LoadString(key string) (string, bool) {
	if s.closed.Load() {
		return "", false
	}
	r, ok := s.lookup(key)
	return r.Val, ok
}

// Append appends the value to dst, allocating only if dst is too small.
func (s *store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return dst, false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return dst, false, nil
	}
	return append(dst, r.Val...), true, nil
}

// AppendValue is the context-free form of [store.Append].
func (s *store) AppendValue(key string, dst []byte) ([]byte, bool) {
	if s.closed.Load() {
		return dst, false
	}
	r, ok := s.lookup(key)
	if !ok {
		return dst, false
	}
	return append(dst, r.Val...), true
}

// View calls fn with the value, borrowed for the duration of the call.
//
// This is the zero-copy read that carries no retention hazard: the borrow ends
// when fn returns, so nothing outlives the call. fn must not retain or modify
// the slice.
func (s *store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	r, ok := s.lookup(key)
	if !ok {
		return false, nil
	}
	return true, fn(unsafeutil.Bytes(r.Val))
}

// ViewValue is the context-free form of [store.View].
func (s *store) ViewValue(key string, fn func([]byte) error) (bool, error) {
	if s.closed.Load() {
		return false, iqkvs.ErrClosed
	}
	r, ok := s.lookup(key)
	if !ok {
		return false, nil
	}
	return true, fn(unsafeutil.Bytes(r.Val))
}

// Exists reports whether key is present, without transferring the value.
func (s *store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	_, ok := s.lookup(key)
	return ok, nil
}

// lookup is the read path.
//
// One hash, one table lookup, and a clock read only when the entry found
// actually has an expiry. With statistics off, nothing here writes to memory
// that another core reads.
func (s *store) lookup(key string) (engine.Record, bool) {
	h := s.table.Hash(key)

	// Passing zero means "no expiry has passed", which is correct for the
	// overwhelmingly common case of a store with no expiring entries, and lets
	// the table decide whether the clock is needed at all.
	r, ok := s.table.Get(h, key, s.nowIfNeeded())

	if s.cfg.Stats == StatsExact {
		s.gets.Add(1)
		if ok {
			s.hits.Add(1)
		} else {
			s.misses.Add(1)
		}
	}
	return r, ok
}

// nowIfNeeded returns the current time, or zero when the store has never had an
// expiring entry.
//
// A zero time makes every expiry comparison false, so a store that never uses
// expiry never reads a clock, which is the difference between an expiry feature
// that is free and one that is merely cheap.
func (s *store) nowIfNeeded() int64 {
	if !s.usesExpiry.Load() {
		return 0
	}
	return s.clock.NowNanos()
}

// --- version tokens --------------------------------------------------------

func (s *store) version(rev uint64) iqkvs.Version {
	token := make([]byte, 16)
	binary.BigEndian.PutUint64(token[:8], s.instance)
	binary.BigEndian.PutUint64(token[8:], rev)
	return iqkvs.Version{Driver: "memory", Token: token}
}

func (s *store) parseVersion(v iqkvs.Version) (uint64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != "memory" || len(v.Token) != 16 ||
		binary.BigEndian.Uint64(v.Token[:8]) != s.instance {
		return 0, iqkvs.ErrInvalidVersion
	}
	return binary.BigEndian.Uint64(v.Token[8:]), nil
}

// --- helpers ---------------------------------------------------------------

func (s *store) expiryFor(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	// Rounded up to the clock's resolution, never down, so an entry never
	// disappears before the caller asked.
	res := s.clock.Resolution()
	if res > 0 {
		if rem := ttl % res; rem != 0 {
			ttl += res - rem
		}
	}
	return s.clock.NowNanos() + int64(ttl)
}

func parseCounter(v string) (int64, error) {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, iqkvs.ErrNotAnInteger
	}
	// Canonical form only: "007" parses as seven but would not round-trip.
	if strconv.FormatInt(n, 10) != v {
		return 0, iqkvs.ErrNotAnInteger
	}
	return n, nil
}

func addChecked(a, delta int64) (int64, error) {
	sum := a + delta
	if (a > 0 && delta > 0 && sum < 0) || (a < 0 && delta < 0 && sum >= 0) {
		return 0, iqkvs.ErrOverflow
	}
	return sum, nil
}
