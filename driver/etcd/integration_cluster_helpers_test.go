package etcd

import (
	"os"
	"testing"
)

// These shared test instruments precede the later campaign and live-cluster cases.
const (
	leaseGrantMethod      = "/etcdserverpb.Lease/LeaseGrant"
	leaseTimeToLiveMethod = "/etcdserverpb.Lease/LeaseTimeToLive"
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
