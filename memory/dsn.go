package memory

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme these stores answer to.
const Scheme = "memory"

// The selectors a connection string puts where a host would go.
//
// Two rather than four. The package has four constructors — two engines, each
// with a bounded form — and whether a store is bounded follows from the
// eviction policy rather than from a selector of its own, which is the shape
// the wrapper contract's reference grammar has and the judgement this file records
// once: memory://balanced?maxentries=1000000&evict=s3fifo is the bounded
// balanced store, and the same string without evict is the unbounded one.
const (
	// FrontReadMostly selects the copy-on-write engine, [NewReadMostly].
	FrontReadMostly = "readmostly"
	// FrontBalanced selects the striped engine, [NewBalanced].
	FrontBalanced = "balanced"
)

// OpenDSN creates a store from a connection string.
//
// memory://readmostly?entries=1000000 and
// memory://balanced?shards=64&maxentries=1000000&evict=s3fifo are the two
// shapes. A string with no selector is refused rather than defaulted: which
// engine to use is criterion 23's question and the two answers suit
// different workloads, so a caller who did not say has not chosen.
func OpenDSN(_ context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	switch cfg.Front {
	case FrontReadMostly:
		return NewReadMostly(cfg), nil
	case FrontBalanced:
		return NewBalanced(cfg), nil
	default:
		// Unreachable: ConfigFromDSN refuses anything else. It is here because
		// a switch on a string with no default is a switch that silently
		// returns a nil store the day somebody adds a selector above.
		return nil, fmt.Errorf("%w: memory: %q is not a store this package has", iqkvs.ErrInvalidArgument, cfg.Front)
	}
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result, and
// then open the store, without the parsing and the opening being one step they
// cannot get between.
//
// The configuration it returns is validated for the engine its selector names,
// so a string that asks for an eviction policy on the engine that cannot keep a
// bound is refused here rather than by a constructor's panic.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}

	var engine EngineKind
	switch cfg.Front {
	case FrontReadMostly:
		engine = EngineCOW
	case FrontBalanced:
		engine = EngineStriped
	case "":
		return Config{}, fmt.Errorf("%w: memory: the connection string names no store; "+
			"write memory://%s or memory://%s, because the two suit different workloads and there is no default",
			iqkvs.ErrInvalidArgument, FrontReadMostly, FrontBalanced)
	default:
		return Config{}, fmt.Errorf("%w: memory: %q is not a store this package has; "+
			"the two are %s and %s", iqkvs.ErrInvalidArgument, cfg.Front, FrontReadMostly, FrontBalanced)
	}
	if err := cfg.Validate(engine); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
