package delta

// The chain is the whole design, and it is invisible from outside the package:
// every operation behaves identically whatever its length. These accessors let
// the external test assert the one thing behaviour cannot show, which is that
// the chain stays bounded and that a collapse actually happened.

// ChainLenForTest returns the number of delta layers published for the shard a
// key falls in.
func ChainLenForTest(t *Table, h uint64) int { return t.shardFor(h).head.Load().n }

// ScanLenForTest returns how many chain entries a lookup in the shard a key
// falls in would walk before it reached the base.
//
// It is the property the design's read-path claim is about, where the chain
// length is only a proxy for it, and the two part company the moment a batch
// puts many entries in one layer.
func ScanLenForTest(t *Table, h uint64) int { return t.shardFor(h).head.Load().scan }

// BaseLenForTest returns the number of entries in the base map of the shard a
// key falls in, which is what a collapse rebuilds.
func BaseLenForTest(t *Table, h uint64) int { return len(t.shardFor(h).head.Load().base) }

// BaseHasForTest reports whether the base map of the shard a key falls in holds
// that key, ignoring anything the chain says about it.
func BaseHasForTest(t *Table, h uint64, key string) bool {
	_, ok := t.shardFor(h).head.Load().base[key]
	return ok
}

// CountForTest returns the entry count carried in the published view for the
// shard a key falls in. Len is the sum of these, so an error here is an error
// in Len that no single-shard test would see.
func CountForTest(t *Table, h uint64) int64 { return t.shardFor(h).head.Load().count }
