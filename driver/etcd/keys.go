package etcd

import (
	"encoding/base64"
	"encoding/binary"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// native returns the cluster key a portable key is stored under.
//
// It is a concatenation rather than an encoding: etcd accepts arbitrary bytes
// in a key, so the caller's key survives unchanged and a person reading the
// cluster sees what the caller wrote.
func (s *Store) native(key string) string { return s.cfg.Prefix + key }

// portable returns the caller's key for a cluster key, and reports whether the
// key belongs to this store's scope at all.
//
// A key outside the scope is skipped rather than returned with the prefix
// still on it, which is the mistake that makes an enumeration look correct and
// hand back keys no subsequent Get will find.
func (s *Store) portable(nativeKey string) (string, bool) {
	if s.cfg.Prefix == "" {
		return nativeKey, true
	}
	return strings.CutPrefix(nativeKey, s.cfg.Prefix)
}

// scopeRange returns the key and range end covering everything this store owns.
//
// The empty prefix is etcd's own convention for the whole keyspace, which is a
// key and an end of one zero byte, and it is why a store with no prefix needs
// [Config.AllowFlush] before it may clear anything.
func (s *Store) scopeRange() (key, end string) {
	return prefixRange(s.cfg.Prefix)
}

// prefixRange returns the key and range end covering every key under a prefix.
func prefixRange(prefix string) (key, end string) {
	if prefix == "" {
		return "\x00", "\x00"
	}
	return prefix, clientv3.GetPrefixRangeEnd(prefix)
}

// rangeOptions turns a portable enumeration into the range one request asks
// for.
//
// The three bounds compose: the scope this store owns, the prefix the caller
// asked for inside it, and the explicit start and end. Each narrows the last,
// and a caller who names a start outside the scope gets the scope's own bound
// rather than a range that reaches another application's keys.
//
// The third result says whether the end is etcd's whole-keyspace sentinel
// rather than a key. The two are the same byte and mean opposite things: a
// range end of one zero byte asks for every key there is, while a key of one
// zero byte is the smallest key a caller can write. Nothing that compares the
// end against a key can tell them apart, so the answer is carried rather than
// recovered.
func (s *Store) rangeOptions(o iqkvs.ScanOptions) (key, end string, whole bool) {
	key, end = prefixRange(s.cfg.Prefix + o.Prefix)
	whole = s.cfg.Prefix+o.Prefix == ""
	if o.Start != "" {
		if start := s.native(o.Start); start > key {
			key = start
		}
	}
	if o.End != "" {
		if stop := s.native(o.End); whole || stop < end {
			end, whole = stop, false
		}
	}
	return key, end, whole
}

// versionOf builds the portable version token from a modification revision.
//
// etcd's revisions are store-wide, monotonic and never reused, so a token needs
// nothing beyond the number: there is no birth stamp here of the kind
// driver/file needs, because no revision this cluster issues can ever name two
// different states of a key.
//
// Eight bytes big-endian rather than decimal text, because the token is opaque
// to callers and a fixed width costs no allocation to compare.
func versionOf(revision int64) iqkvs.Version {
	token := make([]byte, 8)
	//nolint:gosec // a revision is etcd's own counter and is never negative, so the sign change cannot lose information
	binary.BigEndian.PutUint64(token, uint64(revision))
	return iqkvs.Version{Driver: driverName, Token: token}
}

// revisionOf reads the modification revision out of a portable version token.
//
// A zero version is not an error: it is the caller saying they expect the key
// not to exist, and it becomes a comparison on the key's create revision rather
// than on its modification revision.
func revisionOf(op iqkvs.Operation, v iqkvs.Version) (int64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != driverName || len(v.Token) != 8 {
		return 0, invalid(op, iqkvs.ErrInvalidVersion,
			"the token was produced by another driver or is the wrong length; a version belongs to the store that issued it")
	}
	//nolint:gosec // the token was written by versionOf from a non-negative revision, and revisionOf reads only tokens this driver issued
	return int64(binary.BigEndian.Uint64(v.Token)), nil
}

// encodeCursor renders a resumption point for an enumeration.
//
// It carries the revision as well as the key, because an enumeration this
// driver takes is pinned to a revision: a cursor that named only a key would
// resume against whatever the present happened to be, which is the
// enumeration's own definition of a missed key.
func encodeCursor(revision int64, lastKey string) string {
	buf := make([]byte, 8, 8+len(lastKey))
	//nolint:gosec // a revision is etcd's own counter and is never negative
	binary.BigEndian.PutUint64(buf, uint64(revision))
	buf = append(buf, lastKey...)
	return base64.RawURLEncoding.EncodeToString(buf)
}

// decodeCursor reads a resumption point back, for the store whose scope it must
// have come from.
//
// A cursor that does not parse is the caller's mistake rather than the
// cluster's, and it is refused before anything is sent: resuming from a cursor
// this driver cannot read would silently start the enumeration again from the
// beginning, which duplicates everything the caller has already seen.
//
// Parsing is not the whole of reading it. Any text that is base64 of eight
// bytes or more decodes into a revision and a key, and a foreign cursor that
// happened to decode named a revision no cluster has reached and a key outside
// this store, which ended the enumeration at once and handed the caller an
// empty answer rather than a refusal. So the two facts the cursor carries are
// checked against what this store could have written: a revision is positive,
// and a key is inside the scope.
func (s *Store) decodeCursor(cursor string) (revision int64, lastKey string, err error) {
	refuse := func() (int64, string, error) {
		return 0, "", invalid(iqkvs.OpScan, iqkvs.ErrInvalidArgument,
			"the scan cursor is not one this driver issued")
	}
	raw, decodeErr := base64.RawURLEncoding.DecodeString(cursor)
	if decodeErr != nil || len(raw) < 8 {
		return refuse()
	}
	//nolint:gosec // the cursor was written by encodeCursor from a non-negative revision
	revision, lastKey = int64(binary.BigEndian.Uint64(raw[:8])), string(raw[8:])
	if revision <= 0 || !strings.HasPrefix(lastKey, s.cfg.Prefix) {
		return refuse()
	}
	return revision, lastKey, nil
}

// successorOf returns the smallest key greater than the one given, which is how
// a forward enumeration resumes just past what it has already yielded.
func successorOf(key string) string { return key + "\x00" }
