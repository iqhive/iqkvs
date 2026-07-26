package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// The DynamoDB driver's raw-client-versus-adapter suite.
//
// Its cells need DynamoDB Local from dev/integration/compose.yml, which the
// registration names, so a campaign on a machine without the stack leaves it
// out rather than failing, the way it leaves out the Redis and memcached
// suites. See dev/bench/drivers/dynamodb for what its figures price.

// dynamodbPkg is where the cells live.
const dynamodbPkg = "./bench/drivers/dynamodb"

// dynamodbSetup is what the projection charges one preparation of a cell: the
// arms' storage created on the server and the shape's thousand keys written
// through each arm, one request at a time, over loopback.
const dynamodbSetup = 2200 * time.Millisecond

func registerDynamodb() {
	register(Suite{
		Name: "dynamodb",
		Description: "The DynamoDB driver against the client library it adapts, over the stack's DynamoDB Local, with the " +
			"raw-client-versus-adapter shape's sweep on one goroutine; the seam figures are charged at the call site",
		Package:   dynamodbPkg,
		Match:     "^BenchmarkDynamoDBOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     dynamodbOverheadCells(),
		Shapes: []Shape{
			{Cells: dynamodbOverheadCells(), Setups: 1, Setup: dynamodbSetup},
		},
		// The service in dev/integration/compose.yml.
		Backend: "dynamodb",
	})
}

// dynamodbOverheadCells is both arms of every cell of one goroutine, less the
// pipelined cell, held to the cells by the test beside them.
func dynamodbOverheadCells() int {
	const arms = 2
	const goroutineCounts = 1
	const pipelinedCellsPerValueSize = 1
	perValueSize := harness.RemoteCellCount(1, goroutineCounts)/len(harness.RemoteValueLens()) - pipelinedCellsPerValueSize
	return arms * perValueSize * len(harness.RemoteValueLens())
}
