package etcd

import (
	"context"
	"errors"
	"strconv"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// diagnostics are the read-only calls of section 4 this driver issues inside
// Open's one bounded check.
//
// Two of them, and what they cannot learn matters as much as what they can.
// Neither --max-txn-ops, nor the minimum lease life, nor --max-request-bytes is
// readable through the client API, and those three are what actually bound a
// value, a batch and a transaction. So each is configuration, the published
// limits are marked as depending on a configuration nobody read whenever the
// caller did not state them, and a strict Require fails on that flag directly
// rather than on a number this driver invented.
func (s *Store) diagnostics() []driverutil.Diagnostic {
	return []driverutil.Diagnostic{
		{
			Name: "Status",
			// A cluster that answered Status is a cluster this driver has
			// spoken to and read a version from. One that refused it leaves
			// the claim that the data outlives the process unverified, which
			// is the honest reading: nothing else here has seen the cluster's
			// own account of itself.
			Capabilities: iqkvs.CapPersistent,
			Run:          s.probeStatus,
		},
		{
			Name: "MemberList",
			// It decides the durability rather than a capability: a cluster of
			// one member writes to one disk, and calling that replicated would
			// be a claim nobody checked.
			Run: s.probeMembers,
		},
	}
}

// probeStatus reads the cluster's own account of the member this client is
// talking to.
//
// It names one endpoint rather than asking every member, because Open is
// allowed one bounded check and a call per member would make the bound depend
// on the size of somebody's cluster.
func (s *Store) probeStatus(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	endpoint, ok := s.anEndpoint()
	if !ok {
		return nil, driverutil.Denied("Status", errNoEndpoint)
	}

	status, err := s.client.Status(ctx, endpoint)
	if err != nil {
		if permissionDenied(err) {
			return nil, driverutil.Denied("Status", s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}

	if status.Version != "" {
		d.Implementation += ", cluster " + status.Version
	}
	fields := map[string]string{
		"cluster_version": status.Version,
		"leader":          leaderState(status.Leader != 0),
		// The backend's size, which is the whole cluster's rather than this
		// store's scope, and is why Bytes reports unknown rather than this
		// number.
		"backend_bytes": strconv.FormatInt(status.DbSize, 10),
	}
	return fields, nil
}

// probeMembers counts the members that share this keyspace, which is what
// decides whether a write is replicated or merely written to one disk.
func (s *Store) probeMembers(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	members, err := s.client.MemberList(ctx)
	if err != nil {
		if permissionDenied(err) {
			return nil, driverutil.Denied("MemberList", s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}

	voting := 0
	for _, member := range members.Members {
		if !member.IsLearner {
			voting++
		}
	}
	switch {
	case voting > 1:
		// A quorum of members has the write on disk before the cluster answers.
		d.Durability = iqkvs.Replicated
	default:
		// One member is one disk. The write is still fsynced before it is
		// acknowledged, which is the stronger of the two things Fsynced says
		// and the most this deployment can claim.
		d.Durability = iqkvs.Fsynced
	}
	return map[string]string{"voting_members": strconv.Itoa(voting)}, nil
}

// anEndpoint returns an endpoint to ask Status of.
//
// It asks the client rather than the configuration, because a borrowed client's
// endpoints are the caller's and this driver's configuration was forbidden to
// carry them.
func (s *Store) anEndpoint() (string, bool) {
	endpoints := s.client.Endpoints()
	if len(endpoints) == 0 {
		return "", false
	}
	return endpoints[0], true
}

// leaderState renders whether the member this client asked has a leader, in a
// word rather than a boolean, because the probe's fields are text a person
// reads.
func leaderState(present bool) string {
	if present {
		return "present"
	}
	return "absent"
}

// errNoEndpoint reports a client with no endpoints at all, which is a client
// that cannot be asked anything and is reported as a refusal rather than as a
// failure of the store.
var errNoEndpoint = errors.New("iqkvs/etcd: the client reports no endpoints, so there is nothing to ask for a status")
