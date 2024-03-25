package memory

import "github.com/iqhive/iqkvs/memory/internal/engine"

// combinedEngineBytes combines key and value counts for the frontend
// aggregate, preserving the engine's ownership of those counts.
func combinedEngineBytes(table engine.Engine) int64 {
	keys, values := table.Bytes()
	return keys + values
}
