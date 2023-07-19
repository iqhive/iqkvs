package iqkvs

// ValueVisitor enumerates values through a callback. Returning false stops enumeration.
// Named callbacks let drivers share traversal signatures.
type ValueVisitor[V any] func(func(V) bool)

// PairVisitor enumerates pairs through a callback. Returning false stops enumeration.
// A shared callback signature keeps driver traversal adapters interchangeable.
type PairVisitor[K, V any] func(func(K, V) bool)
