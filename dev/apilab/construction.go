package apilab

import (
	"context"
	"strconv"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// criterion 22: how a store is constructed, and what the registry costs.
//
// the wrapper contract gives the construction workload seven criteria and six of them are
// not timed cells: the module graph and the binary size are build
// measurements, registration races, duplicate registration and test isolation
// are tests that exist, and error quality is a judgement. What is left, and
// what this measures, is the one thing a benchmark can answer: what registering
// a set of schemes and resolving the first Open costs.
//
// It is here rather than in a suite because it is a question about this
// library's own surface, which is what this package is for and where the other
// four such decisions were argued from.

// SchemeCount is how many schemes the registry prototype is filled with.
//
// A few more than the bundle has, so that the answer is not one this library's
// own driver count happens to make flattering.
const SchemeCount = 16

// nothing opens a store that keeps nothing, which is what a registry benchmark
// wants: the cost being measured is reaching the opener rather than what the
// opener does.
func nothing(context.Context, dsn.URL) (iqkvs.Store, error) { return nothingStore{}, nil }

// nothingStore is the smallest thing that satisfies the interface.
type nothingStore struct{}

func (nothingStore) Get(context.Context, string) ([]byte, bool, error) { return nil, false, nil }
func (nothingStore) Set(context.Context, string, []byte) error         { return nil }
func (nothingStore) Delete(context.Context, string) error              { return nil }

// FillRegistry builds a registry with SchemeCount schemes on it.
//
// This is the cost a program pays once at startup, and the reason the timed
// registration workload matters: a registry that cost a program a measurable
// pause before it had opened anything would be an argument for the explicit
// constructors being the only mechanism.
func FillRegistry() *dsn.Registry {
	r := dsn.NewRegistry()
	for i := range SchemeCount {
		r.MustRegister("scheme"+strconv.Itoa(i), nothing)
	}
	return r
}

// ResolveThrough opens one connection string through a registry that is already
// populated.
//
// It is the other half: what every construction after the first costs, which is
// a map lookup and a parse rather than a registration.
func ResolveThrough(ctx context.Context, r *dsn.Registry, raw string) (iqkvs.Store, error) {
	return r.Open(ctx, raw)
}
