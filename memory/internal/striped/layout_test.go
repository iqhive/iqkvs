package striped

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// ShardTypeForTest exposes the shard's layout to the package's external test.
func ShardTypeForTest() reflect.Type { return goutil.TypeFor[shard]() }

// Sharding exists so that goroutines working on unrelated keys do not contend.
// If two shards share a cache line they contend anyway, through the hardware
// rather than through the lock, and no amount of shard tuning fixes it.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	if size > 4*cacheLine {
		t.Errorf("a shard is %d bytes; that much padding per shard is worth questioning", size)
	}
}
