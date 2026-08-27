package swisslock

import "testing"

// A table built with no shard count gets the default one.
func TestAShardCountOfZeroTakesTheDefault(t *testing.T) {
	if n := New(Config{}).Shards(); n != DefaultShards {
		t.Errorf("a table built with no shard count has %d shards, want the default %d", n, DefaultShards)
	}
}
