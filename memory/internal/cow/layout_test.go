package cow

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// ShardTypeForTest exposes the shard's layout to the package's external test,
// which is where the cache-line assertions live.
func ShardTypeForTest() reflect.Type { return goutil.TypeFor[shard]() }

func TestShardFitsWholeCacheLines(t *testing.T) {
	const cacheLine = 64
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
}
