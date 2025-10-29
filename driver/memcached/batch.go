package memcached

import (
	"bytes"
	"context"
	"slices"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads several keys.
//
// The results are appended to dst, which is what [iqkvs.BatchReader] asks for:
// a caller with a reusable buffer passes the same slice every time and pays no
// allocation per batch, and a caller who has already put results in it keeps
// them. Truncating it instead would discard entries this call was never given
// anything to say about.
//
// They are appended in the caller's order with one entry per key, which is what
// lets a caller match them by position without trusting a map's iteration
// order. A key that was not there is an entry with Found false rather than a
// missing entry or an error, because a miss is an answer.
//
// The batch is split into requests of at most [Config.MaxKeysPerRequest] and
// each request is sent to the servers that own its keys, which the protocol
// implementations decide. Splitting rather than refusing is why the published
// batch limit is no limit at all.
func (s *store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.guard(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
			return dst, err
		}
	}

	// The caller's own entries stay where they are and this call's results
	// follow them, so every index below is taken from where the appending
	// started rather than from the start of the slice.
	base := len(dst)
	out := slices.Grow(dst, len(keys))
	for _, key := range keys {
		out = append(out, iqkvs.GetResult{Key: key})
	}
	if len(keys) == 0 {
		return out, nil
	}

	for _, chunk := range driverutil.Chunk(len(keys), s.cfg.MaxKeysPerRequest) {
		// The encoded spelling is what the server answers with, so the results
		// are matched by it. A key can appear more than once in a request,
		// which is why each spelling maps to every position it occupies rather
		// than to one: a caller who asked for the same key twice is entitled to
		// the value twice, and a map that kept only the last position would
		// leave the first entry reported as a miss. The map is built per
		// request rather than once, so that a reply to this request fills only
		// the positions this request asked about: a duplicate that fell into a
		// later request is answered by that request's own reply, which is the
		// later reading of a store another client is also writing to.
		encoded := make([]string, 0, chunk[1]-chunk[0])
		positions := make(map[string][]int, chunk[1]-chunk[0])
		for i, key := range keys[chunk[0]:chunk[1]] {
			spelling := s.encodeKey(key)
			encoded = append(encoded, spelling)
			positions[spelling] = append(positions[spelling], base+chunk[0]+i)
		}
		err := s.tr.getMany(ctx, encoded, func(it item) {
			// A value for a key this batch did not ask for is not something to
			// attribute to one it did, so an unknown spelling is dropped. The
			// note below the loop is what says why nothing here checks for it.
			for n, index := range positions[it.key] {
				value := it.value
				if n > 0 {
					// The second and later positions of a repeated key get a
					// copy of their own. Section 19 gives the caller the
					// slice, so two results sharing one array would let a
					// caller who wrote through one find the other changed, and
					// a caller who asked for the same key twice would have
					// been given one value twice rather than two.
					value = bytes.Clone(it.value)
				}
				out[index].Value = value
				out[index].Found = true
			}
		})
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
	}

	// There is no alignment check here and there is nothing for one to decide.
	// Every result was created from the caller's key, in the caller's order,
	// before anything was sent, and a reply fills one by the spelling the
	// server echoed rather than by its position in the stream. A reply that
	// lost an item leaves a result reported as a miss, and a reply carrying a
	// key this batch did not ask for fills nothing. A check comparing the keys
	// afterwards would be comparing this function's output with its own input.
	return out, nil
}

// SetMany writes several items.
//
// memcached has no multi-key write and no way to make one indivisible, so this
// is one storage command per item and the descriptor says so: there is no
// atomic batch here, and a batch that fails part way through has applied the
// part that succeeded. The per-item failures are collected by position rather
// than by key, so an error can be logged without disclosing what was stored.
func (s *store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	for _, it := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, it.Key, it.Value); err != nil {
			return err
		}
		if it.TTL < 0 {
			return driverutil.Invalid(iqkvs.OpSetMany, driverName, iqkvs.ErrInvalidTTL)
		}
	}

	errs := make([]error, len(items))
	for i, it := range items {
		expiry, err := s.expiry(iqkvs.OpSetMany, it.TTL)
		if err != nil {
			errs[i] = err
			continue
		}
		out, err := s.tr.write(ctx, writeRequest{
			key:    s.encodeKey(it.Key),
			value:  it.Value,
			expiry: expiry,
			mode:   modeSet,
		})
		switch {
		case err != nil:
			errs[i] = s.wrap(iqkvs.OpSetMany, err, true)
		case out.result != writeStored:
			errs[i] = s.wrap(iqkvs.OpSetMany,
				protocolErr(s.tr.protocol(), "a plain write to be stored"), true)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys.
//
// Deleting a key that is not there is not an error here either, for the reason
// [store.Delete] gives.
func (s *store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}

	errs := make([]error, len(keys))
	for i, key := range keys {
		if _, err := s.tr.remove(ctx, s.encodeKey(key), 0, false); err != nil {
			errs[i] = s.wrap(iqkvs.OpDeleteMany, err, true)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}
