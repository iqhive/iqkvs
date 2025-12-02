package redis

import (
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestConsistencyFollowsWhereAReadMayBeAnswered pins the field a portable
// caller branches on.
//
// It is the field this phase's opening singles out. Everything above a driver
// acts on what the descriptor says, so a descriptor that overstates a backend's
// guarantee is worse than one that claims nothing: the claim is acted on. Two
// configurations here put a read somewhere other than the one server that holds
// the authoritative value, and each of them has to say so in the field rather
// than in a note that nothing branches on.
//
// Every row is a store this driver built, which is what makes the
// configuration worth reading: Open dialled from it. The borrowed case is the
// test below, and it is a different answer for the same reason.
//
// The descriptor is built from the configuration alone, so this needs no
// server, which is why it can state every combination rather than the ones a
// test happens to be able to open.
func TestConsistencyFollowsWhereAReadMayBeAnswered(t *testing.T) {
	for _, row := range []struct {
		name   string
		config Config
		want   iqkvs.Consistency
	}{
		{
			name:   "OneServerAnswersEveryRead",
			config: Config{Addrs: []string{"h:6379"}},
			want:   iqkvs.Linearizable,
		},
		{
			name:   "AReplicaMayNotHoldTheLatestWrite",
			config: Config{Addrs: []string{"h:6379"}, Cluster: true, ReadFromReplicas: true},
			want:   iqkvs.Eventual,
		},
		{
			name:   "ACachedReadIsAnsweredInThisProcess",
			config: Config{Addrs: []string{"h:6379"}, ClientSideCacheTTL: time.Second},
			want:   iqkvs.Eventual,
		},
		{
			name: "BothAtOnce",
			config: Config{
				Addrs: []string{"h:6379"}, Cluster: true,
				ReadFromReplicas: true, ClientSideCacheTTL: time.Second,
			},
			want: iqkvs.Eventual,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			// The ownership Open records, because it is what makes the
			// configuration the description of the client: the zero value is
			// Borrowed, and a borrowed client's routing is not this
			// configuration's.
			store := &Store{cfg: driverutil.KeepConfig(row.config), own: driverutil.Owned}
			// The same assignment the constructor makes, so that Require reads
			// the descriptor rather than a zero value.
			store.desc = store.describe()
			if desc := store.Descriptor(); desc.Consistency != row.want {
				t.Errorf("the descriptor reports %v consistency, want %v", desc.Consistency, row.want)
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{MinConsistency: row.want}); err != nil {
				t.Errorf("a caller requiring what the descriptor reports was refused: %v", err)
			}
		})
	}
}

// TestABorrowedClientIsDescribedAsTheClientRatherThanTheConfiguration is the
// same field over the constructor that did not choose it.
//
// New borrows a client somebody else dialled, and refuses every configuration
// field that describes dialling, so there is nothing left in the configuration
// that says where a read goes or whether the connection is secured. Stating
// linearizable there would state what Open would have built. The two clients
// below differ in exactly the way that decides the field, one sending reads to
// a replica and one not, and this driver cannot tell them apart: they must
// therefore produce the same descriptor, and the value both produce has to be
// the one that claims nothing.
func TestABorrowedClientIsDescribedAsTheClientRatherThanTheConfiguration(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	client := func(tb testing.TB, toReplicas bool) rueidis.Client {
		tb.Helper()
		option := rueidis.ClientOption{
			InitAddress:       []string{h.server.Addr()},
			ForceSingleClient: true,
			DisableCache:      true,
			DisableRetry:      true,
		}
		if toReplicas {
			option.SendToReplicas = func(cmd rueidis.Completed) bool { return cmd.IsReadOnly() }
			option.ForceSingleClient = false
			option.Standalone = rueidis.StandaloneOption{ReplicaAddress: []string{h.server.Addr()}}
		}
		c, err := rueidis.NewClient(option)
		if err != nil {
			tb.Fatalf("building a client to lend: %v", err)
		}
		tb.Cleanup(c.Close)
		return c
	}

	for _, row := range []struct {
		name       string
		toReplicas bool
	}{
		{name: "ReadsGoToTheServer"},
		{name: "ReadsGoToAReplica", toReplicas: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			store, err := New(t.Context(), client(t, row.toReplicas), Config{Name: "borrowed"})
			if err != nil {
				t.Fatalf("opening a store over a borrowed client: %v", err)
			}
			t.Cleanup(func() { _ = store.Close() })

			desc := store.Descriptor()
			if desc.Consistency != iqkvs.ConsistencyUnknown {
				t.Errorf("the descriptor reports %v over a client this driver did not build", desc.Consistency)
			}
			// The consequence a caller sees: every consistency requirement is
			// refused, including the weakest, rather than one of them being
			// accepted on a guess.
			for _, want := range []iqkvs.Consistency{iqkvs.Eventual, iqkvs.Linearizable} {
				if err := iqkvs.Require(store, iqkvs.Requirements{MinConsistency: want}); err == nil {
					t.Errorf("a caller requiring %v consistency was accepted by a store that cannot see where a read goes", want)
				}
			}
			// Transport security is the client's too, and saying nothing about
			// it reads as "off" to somebody looking at a descriptor.
			if strings.Contains(desc.Implementation, "transport security on") {
				t.Errorf("the implementation claims transport security the configuration was forbidden to set: %q", desc.Implementation)
			}
			if !strings.Contains(desc.Implementation, "transport security the caller's") {
				t.Errorf("the implementation says nothing about transport security, which reads as off: %q", desc.Implementation)
			}
			if !desc.Limits.ConfigDependent {
				t.Error("the published limits are not marked as depending on a configuration nobody read")
			}
		})
	}
}
