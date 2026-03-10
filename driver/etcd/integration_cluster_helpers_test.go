package etcd

import (
	"os"
	"testing"
)

func integrationCluster(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	endpoints := endpointsFrom(tb, etcdClusterVar, false)
	if endpoints == nil {
		tb.Skipf("%s is unset, so the cases that need three members did not run; the compose stack has a three-member service in it and this variable is how a run names its endpoints", etcdClusterVar)
	}
	if len(endpoints) < 3 {
		tb.Fatalf("%s names %d endpoint(s); the cases that need a leader to move and a member to lag cannot decide anything against fewer than three", etcdClusterVar, len(endpoints))
	}
	return endpoints
}

// firstDifference returns the index of the first byte at which two strings
// differ, or their common length when one is a prefix of the other.
//
// It is what a failure about two renderings can say instead of the renderings,
// when the failure fires precisely because one of them may carry a credential.
func firstDifference(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

const (
	putMethod = "/etcdserverpb.KV/Put"
	txnMethod = "/etcdserverpb.KV/Txn"
)
