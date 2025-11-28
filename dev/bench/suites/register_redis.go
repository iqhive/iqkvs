package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"time"
)

// registerRedis prices the first rueidis adapter on a standalone server.
// The dual-client parallel and cluster comparison is delivered with its prerequisites.
func registerRedis() {
	cells := 2 * harness.RemoteCellCount(1, 1)
	register(Suite{Name: "redis", Description: "Serial standalone rueidis raw-client versus adapter overhead", Package: "./bench/drivers/redis", Match: "^BenchmarkRedisOverhead$", BenchTime: harness.BenchTime, Count: harness.Count, Cells: cells, Shapes: []Shape{{Cells: cells, Setups: 1, Setup: 120 * time.Millisecond}}, Backend: "redis8"})
}
