package bounded

import (
	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// DefaultPolicy is the eviction policy an empty [Config.Policy] selects.
const DefaultPolicy = "s3fifo"

// RejectPolicy is the one name in [PolicyNames] whose policy discards nothing,
// refusing the write instead.
//
// It is a constant because two things depend on which policy that is: the
// switch below, and the refusal of an admission filter alongside it, since a
// policy that never gives a slot up poses no question for a filter to answer.
// A second never-evicting policy has to be refused there too, and the front
// end's TestOnlyTheNamedPolicyNeverDiscardsAnything is what says so.
const RejectPolicy = "reject"

// PolicyNames returns the names [Config.Policy] accepts, in a fixed order.
//
// It is a function rather than a table because a package-level slice is
// mutable global state whatever the intention, and a caller that sorted or
// truncated the returned slice would change what every later caller saw.
func PolicyNames() []string {
	return []string{"s3fifo", "fifo", "clock", "lru", "approxlru", "sampledlfu", RejectPolicy}
}

// newPolicy builds the named policy, and reports whether the name is one of
// [PolicyNames].
//
// It is a switch rather than a map for the same reason [PolicyNames] is a
// function: a package-level map from name to constructor is mutable global
// state, and a switch is what the compiler can see through anyway.
func newPolicy(name string, cfg evict.Config) (evict.Policy, bool) {
	switch name {
	case "", DefaultPolicy:
		return evict.NewS3FIFO(cfg), true
	case "fifo":
		return evict.NewFIFO(cfg), true
	case "clock":
		return evict.NewCLOCK(cfg), true
	case "lru":
		return evict.NewLRU(cfg), true
	case "approxlru":
		return evict.NewApproxLRU(cfg), true
	case "sampledlfu":
		return evict.NewSampledLFU(cfg), true
	case RejectPolicy:
		return evict.NewReject(cfg), true
	default:
		return nil, false
	}
}
