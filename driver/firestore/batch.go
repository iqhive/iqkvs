package firestore

import (
	"bytes"
	"context"
	"fmt"
	"maps"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads with BatchGetDocuments, GetChunk names a request.
//
// The server collapses a name asked for twice and streams its answers in any
// order, so the results are put back in the order the keys were given, with
// every duplicate answered, each with a value of its own.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst
	var names []string
	seen := map[string]bool{}
	for _, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil && !seen[key] {
			seen[key] = true
			names = append(names, s.docName(key))
		}
	}
	found := map[string]*pb.Document{}
	for _, c := range driverutil.Chunk(len(names), s.cfg.GetChunk) {
		docs, err := s.lookup(ctx, names[c[0]:c[1]], maskAll, readAt{})
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
		maps.Copy(found, docs)
	}
	now := s.now()
	given := map[string]bool{}
	added := out[len(dst):]
	for i := range added {
		if added[i].Err != nil {
			continue
		}
		d, ok := found[s.docName(added[i].Key)]
		if !ok {
			continue
		}
		st, ok := parse(d, true, s.keys.tag())
		if !ok {
			added[i].Err = corrupt(iqkvs.OpGetMany)
			continue
		}
		if !st.live(now) {
			continue
		}
		value := st.value
		if given[added[i].Key] {
			value = bytes.Clone(value)
		}
		given[added[i].Key] = true
		added[i].Value, added[i].Found = value, true
	}
	return out, nil
}

// SetMany writes with BatchWrite, which is not atomic and may apply the writes
// of one request in any order. It also refuses a request naming one document
// twice, so a key named twice has its second write sent in a later request,
// after the first has been answered, and the last write named is the one that
// stands. Each failure is reported at its item's position.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	now := s.now()
	var rounds [][]int
	occurrence := map[string]int{}
	for i, item := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); errs[i] != nil {
			continue
		}
		r := occurrence[item.Key]
		occurrence[item.Key] = r + 1
		if r == len(rounds) {
			rounds = append(rounds, nil)
		}
		rounds[r] = append(rounds[r], i)
	}
	for _, round := range rounds {
		writes := make([]*pb.Write, len(round))
		for j, i := range round {
			writes[j] = s.replaceWrite(items[i].Key, items[i].Value, expiryAfter(now, items[i].TTL), preNone, nil)
		}
		s.batchWrite(ctx, iqkvs.OpSetMany, writes, func(j int) []int { return round[j : j+1] }, errs)
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes keys with BatchWrite. Deleting a key twice is deleting it
// once, so each key is sent once and its answer stands at every position that
// named it.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	positions := map[string][]int{}
	var order []string
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] != nil {
			continue
		}
		if _, ok := positions[key]; !ok {
			order = append(order, key)
		}
		positions[key] = append(positions[key], i)
	}
	writes := make([]*pb.Write, len(order))
	for j, key := range order {
		writes[j] = s.deleteWrite(key, preNone, nil)
	}
	s.batchWrite(ctx, iqkvs.OpDeleteMany, writes, func(j int) []int { return positions[order[j]] }, errs)
	return driverutil.CollectBatchErrors(errs)
}

// batchWrite sends writes in requests of at most WriteChunk writes and the
// request size limit, and records each failure at the positions at(j) names
// for write j. A request that fails as a whole fails every write it carried.
func (s *Store) batchWrite(ctx context.Context, op iqkvs.Operation, writes []*pb.Write, at func(j int) []int, errs []error) {
	budget := maxRequestBytes - requestOverhead(s.database)
	start := 0
	for start < len(writes) {
		end, size := start, 0
		for end < len(writes) && end-start < s.cfg.WriteChunk {
			n := proto.Size(writes[end]) + 8
			if end > start && size+n > budget {
				break
			}
			size += n
			end++
		}
		resp, err := s.client.BatchWrite(s.outgoing(ctx), &pb.BatchWriteRequest{Database: s.database, Writes: writes[start:end]}, noRetry)
		switch {
		case err != nil:
			wrapped := s.wrap(op, err, true)
			for j := start; j < end; j++ {
				for _, i := range at(j) {
					errs[i] = wrapped
				}
			}
		default:
			statuses := resp.GetStatus()
			for j := start; j < end; j++ {
				var werr error
				switch k := j - start; {
				case k >= len(statuses):
					werr = s.wrap(op, status.Error(codes.Unknown, ""), true)
				case statuses[k].GetCode() != int32(codes.OK):
					werr = s.wrap(op, status.ErrorProto(statuses[k]), true)
				}
				if werr != nil {
					for _, i := range at(j) {
						errs[i] = werr
					}
				}
			}
		}
		start = end
	}
}

// AtomicSetMany writes every item or none, in one commit. A key named twice
// is written with its last value. A batch over the published limits is
// refused before anything is sent.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	payload := 0
	for _, item := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); err != nil {
			return err
		}
		payload += len(item.Key) + len(item.Value)
	}
	if len(items) == 0 {
		return nil
	}
	now := s.now()
	writes := make([]*pb.Write, len(items))
	for i, item := range items {
		writes[i] = s.replaceWrite(item.Key, item.Value, expiryAfter(now, item.TTL), preNone, nil)
	}
	return s.atomic(ctx, iqkvs.OpSetMany, writes, payload)
}

// AtomicDeleteMany removes every key or none, in one commit.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	payload := 0
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
		payload += len(key)
	}
	if len(keys) == 0 {
		return nil
	}
	writes := make([]*pb.Write, len(keys))
	for i, key := range keys {
		writes[i] = s.deleteWrite(key, preNone, nil)
	}
	return s.atomic(ctx, iqkvs.OpDeleteMany, writes, payload)
}

// atomic commits writes as one, after holding them to the published limits
// and to the request size, measured as it will be sent.
func (s *Store) atomic(ctx context.Context, op iqkvs.Operation, writes []*pb.Write, payload int) error {
	if err := s.fits(op, writes, payload, nil); err != nil {
		return err
	}
	if _, err := s.commit(ctx, writes, nil); err != nil {
		return s.wrap(op, err, true)
	}
	return nil
}

// fits refuses a commit over a published limit or over the request limit.
func (s *Store) fits(op iqkvs.Operation, writes []*pb.Write, payload int, txn []byte) error {
	switch {
	case len(writes) > maxBatchOps:
		return tooLarge(op, fmt.Sprintf("a commit holds at most %d writes and this one has %d", maxBatchOps, len(writes)))
	case payload > s.maxBatchBytes:
		return tooLarge(op, fmt.Sprintf("a commit carries at most %d bytes of keys and values and this one has %d", s.maxBatchBytes, payload))
	case proto.Size(s.commitRequest(writes, txn)) > maxRequestBytes:
		return tooLarge(op, fmt.Sprintf("the commit request is larger than Firestore's %d-byte request limit", maxRequestBytes))
	}
	return nil
}
