package integration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Service identifies an isolated backend endpoint. The resolver is
// independent of adapters, so clients can share endpoint configuration
// without importing a driver.
type Service string

// Endpoint names supported by the resolver.
const (
	// Redis7 is the older Redis in the support window, with keyspace
	// notifications on and no persistence.
	Redis7 Service = "redis7"
	// Redis8 is the newer Redis, with the append-only file on, so that a
	// durability claim can be probed against a server that has one.
	Redis8 Service = "redis8"
	// RedisACL is a Redis whose default user is denied CONFIG, so that a probe
	// which refuses to guess is held to a server that really refuses. It is
	// also the one server in this file that refuses a credential, because a
	// user it has never heard of is refused by any Redis with an access
	// control list.
	RedisACL Service = "redisacl"
	// Valkey8 is the fork, which shares the mapping and not the version
	// numbering.
	Valkey8 Service = "valkey8"
	// Valkey9 provides a second fork release for cross-version checks.
	Valkey9 Service = "valkey9"
	// RedisCluster1, RedisCluster2 and RedisCluster3 are the three nodes of the
	// cluster, on this machine's own network namespace for the reason
	// [PlacementHost] gives.
	RedisCluster1 Service = "rediscluster1"
	// RedisCluster2 is the second node of that cluster.
	RedisCluster2 Service = "rediscluster2"
	// RedisCluster3 is the third node of that cluster.
	RedisCluster3 Service = "rediscluster3"
	// RedisClusterInit joins the three nodes into a cluster and exits. It is a
	// service with no listener of its own, which is why [PlacementNone] exists.
	RedisClusterInit Service = "redisclusterinit"
	// Memcached is the 1.6 server, deliberately small, so that the limits a
	// descriptor publishes are probed against a server that enforces them.
	Memcached Service = "memcached"
	// Memcached2 is the second one. Two servers are the smallest deployment in
	// which two clients that hash differently put one key in two places.
	Memcached2 Service = "memcached2"
	// Etcd36 is the older etcd in the support window.
	Etcd36 Service = "etcd36"
	// Etcd37 is the newer etcd.
	Etcd37 Service = "etcd37"
	// EtcdC1, EtcdC2 and EtcdC3 are the three members of the etcd cluster, so
	// that a claim about a quorum is made against one.
	EtcdC1 Service = "etcdc1"
	// EtcdC2 is the second member of that cluster.
	EtcdC2 Service = "etcdc2"
	// EtcdC3 is the third member of that cluster.
	EtcdC3 Service = "etcdc3"
	// Toxiproxy is the fault injector in front of the others, reached through
	// its control API.
	Toxiproxy Service = "toxiproxy"
	// Bigtable identifies the gcloud Bigtable emulator endpoint.
	Bigtable Service = "bigtable"
	// DynamoDB identifies the in-memory DynamoDB Local endpoint.
	DynamoDB Service = "dynamodb"
	// Consul identifies a single dev-mode agent.
	Consul Service = "consul"
	// Firestore identifies the in-memory Firestore emulator. Separate project
	// names isolate clients because the emulator keeps each requested project.
	Firestore Service = "firestore"

	// The SQL engines, under the compose profile sql. Each group adds its
	// services inside its own block.

	// --- SQL: postgres-base
	// Postgres15 is PostgreSQL 15, the oldest the driver supports, with no TLS.
	Postgres15 Service = "postgres15"
	// Postgres18 is PostgreSQL 18, the newest, with no TLS.
	Postgres18 Service = "postgres18"

	// --- SQL: mysql-base
	// MySQL84 is MySQL 8.4, with the self-signed certificate it generates.
	MySQL84 Service = "mysql84"
	// MariaDB118 is MariaDB 11.8.
	MariaDB118 Service = "mariadb118"

	// --- SQL: coverage
	// MySQL9 is MySQL 9.7, the newest 9.x, with the self-signed certificate
	// it generates.
	MySQL9 Service = "mysql9"
	// MariaDB12 is MariaDB 12.3, the newest 12.x.
	MariaDB12 Service = "mariadb12"
	// PgBouncer is PgBouncer 1.25 in transaction pooling mode with
	// max_prepared_statements = 0, in front of Postgres18.
	PgBouncer Service = "pgbouncer"
)

// Placement says how a service joins a network and therefore how this machine
// reaches it.
//
// It exists because the stack stopped being one shape. Most services are on the
// compose network with a port published on this machine, and for those the host
// port and the container port are two different numbers that the compose file
// maps to each other. Two other shapes arrived with the cluster work and
// neither can be described that way, so the difference is named here rather
// than being a special case inside each check.
type Placement uint8

// The placements a service may have, and no others.
const (
	// PlacementPublished is a service on the compose network whose port the
	// compose file publishes on this machine. The two numbers differ and the
	// mapping between them is in the file's ports list.
	PlacementPublished Placement = iota

	// PlacementHost is a service sharing this machine's network namespace,
	// which publishes nothing because there is nothing to publish: the port it
	// binds is already a port of this machine, so the host port and the
	// container port are one number, and that number is in the service's
	// command rather than in a ports list.
	//
	// The Redis cluster nodes are here, and the compose file says why: a
	// cluster node gossips the address it announces, so a node announcing
	// loopback from inside its own namespace sends its peers to themselves,
	// and a node announcing its container address gives a client on this
	// machine an address it cannot reach. One namespace makes one address true
	// for both.
	PlacementHost

	// PlacementNone is a service with no listener at all: a one-shot that does
	// its work and exits. Nothing dials it, so it has no port in any of the
	// three places, and a test that asked for its address is asking for
	// something that does not exist.
	PlacementNone
)

// String names the placement, for a refusal that has to say why a service has
// no address.
func (p Placement) String() string {
	switch p {
	case PlacementPublished:
		return "on the compose network with its port published on this machine"
	case PlacementHost:
		return "on this machine's own network namespace"
	case PlacementNone:
		return "a one-shot with no listener"
	default:
		return "placement(" + strconv.Itoa(int(p)) + ")"
	}
}

// Placement returns how this service joins a network.
//
// It is a switch here and a reading of the compose file in the test beside it,
// for the reason [Service.hostPort] gives about the numbers: a parser here
// would make this package agree with whatever the file said.
func (s Service) Placement() Placement {
	switch s {
	case RedisCluster1, RedisCluster2, RedisCluster3:
		return PlacementHost
	case RedisClusterInit:
		return PlacementNone
	default:
		return PlacementPublished
	}
}

// Services returns every service the compose file defines.
//
// It is a function and not a variable because a package-level slice is
// package-level state: a test that sorted it, or appended to it, would change
// what every later test in the binary saw.
func Services() []Service {
	return []Service{
		Redis7, Redis8, RedisACL, Valkey8, Valkey9,
		RedisCluster1, RedisCluster2, RedisCluster3, RedisClusterInit,
		Memcached, Memcached2,
		Etcd36, Etcd37, EtcdC1, EtcdC2, EtcdC3,
		Toxiproxy, Bigtable, DynamoDB, Consul, Firestore,
		// --- SQL: postgres-base
		Postgres15, Postgres18,
		// --- SQL: mysql-base
		MySQL84, MariaDB118,
		// --- SQL: coverage
		MySQL9, MariaDB12, PgBouncer,
	}
}

// EnabledVar is the variable that says the container stack is meant to be up.
const EnabledVar = "IQKVS_IT"

// AllowNonLocalVar is the variable by which an operator takes responsibility
// for an address that is not on this machine.
//
// It exists because the rule about shared infrastructure is about consequences
// rather than about syntax. An address on the loopback interface is provably
// nobody else's; anything else may be a colleague's development server or, on a
// bad day, something real, and a test that clears a prefix is not a thing to
// point at either by accident.
const AllowNonLocalVar = "IQKVS_IT_ALLOW_NONLOCAL"

// composeFile is where the addresses come from, named in refusals so that the
// reader of one knows which file to look in.
const composeFile = "dev/integration/compose.yml"

// dialTimeout bounds a reachability check. A container that has not answered in
// this long is not up, and a test that waits longer reports the same thing
// later.
const dialTimeout = 5 * time.Second

// ErrNoSuchService reports a service the compose file does not define.
//
// It is a refusal rather than a default, because inventing an address for an
// unknown name is exactly the way a test ends up pointing at something nobody
// declared.
var ErrNoSuchService = errors.New("integration: no such service in " + composeFile)

// ErrNoListener reports a service that has no port for anything to dial.
//
// It is separate from [ErrNoSuchService] because the two send a reader to
// different places: one means the name is wrong, and the other means the name
// is right and the service is a one-shot that does its work and exits.
var ErrNoListener = errors.New("integration: this service in " + composeFile + " has no listener")

// ErrNotOnTheComposeNetwork reports a service the fault injector cannot be put
// in front of.
//
// Toxiproxy dials its upstream from the compose network, and a service sharing
// this machine's network namespace has no address on that network at all, so
// there is nothing for the upstream to be. Saying so is better than inventing
// the gateway's address, which is a different address on every machine and a
// route out of the compose network on all of them.
var ErrNotOnTheComposeNetwork = errors.New("integration: this service in " + composeFile + " is not on the compose network")

// ErrForeignAddress reports an address that came from neither the compose file
// nor an explicit variable this package knows about.
var ErrForeignAddress = errors.New("integration: address from neither " + composeFile + " nor an explicit variable")

// Source says where an address came from.
type Source uint8

// The sources an address may have, and no others.
const (
	// SourceCompose is the port the compose file publishes on this machine.
	SourceCompose Source = iota
	// SourceEnvironment is an address an operator supplied deliberately.
	SourceEnvironment
)

// String names the source, for a message that has to say where an address came
// from.
func (s Source) String() string {
	switch s {
	case SourceCompose:
		return composeFile
	case SourceEnvironment:
		return "the environment"
	default:
		return "source(" + strconv.Itoa(int(s)) + ")"
	}
}

// AddressVar returns the variable that overrides this service's address.
func (s Service) AddressVar() string {
	return "IQKVS_IT_" + strings.ToUpper(string(s)) + "_ADDR"
}

// UpstreamVar returns the variable that overrides the address toxiproxy dials
// for this service, which is inside the compose network and not on this
// machine.
func (s Service) UpstreamVar() string {
	return "IQKVS_IT_" + strings.ToUpper(string(s)) + "_UPSTREAM"
}

// hostPort returns the port on this machine that reaches this service.
//
// For a published service that is the port the compose file maps to the
// container's; for a service on this machine's own network namespace it is the
// port the service binds, because there is no mapping and the two numbers are
// one. A service with no listener has no such port and says so.
//
// The ports are here rather than parsed out of the compose file on purpose: a
// parser here would make this package agree with whatever the file said,
// including with a mistake in it, and the README's table is the third place the
// same numbers appear. The agreement of the three is a test instead, so that an
// edit to one of them is a failure somebody reads rather than a change this
// package silently follows.
func (s Service) hostPort() (int, bool) {
	switch s {
	case Redis7:
		return 16379, true
	case Redis8:
		return 16380, true
	case Valkey8:
		return 16381, true
	case Valkey9:
		return 16382, true
	case RedisACL:
		return 16383, true
	case RedisCluster1:
		return 16384, true
	case RedisCluster2:
		return 16385, true
	case RedisCluster3:
		return 16386, true
	case Memcached:
		return 21211, true
	case Memcached2:
		return 21212, true
	case Etcd36:
		return 22379, true
	case Etcd37:
		return 22380, true
	case EtcdC1:
		return 22381, true
	case EtcdC2:
		return 22382, true
	case EtcdC3:
		return 22383, true
	case Toxiproxy:
		return 18474, true
	case Bigtable:
		return 18086, true
	case DynamoDB:
		return 28000, true
	case Consul:
		return 28500, true
	case Firestore:
		return 28080, true
	// --- SQL: postgres-base
	case Postgres15:
		return 25415, true
	case Postgres18:
		return 25418, true
	// --- SQL: mysql-base
	case MySQL84:
		return 23384, true
	case MariaDB118:
		return 23318, true
	// --- SQL: coverage
	case MySQL9:
		return 23397, true
	case MariaDB12:
		return 23312, true
	case PgBouncer:
		return 25440, true
	default:
		return 0, false
	}
}

// containerPort returns the port the service listens on inside its own network
// namespace, which is what an upstream address needs and what a host port maps
// to.
//
// A service on this machine's namespace has no separate number: it binds a port
// of this machine directly, so this returns the same one [Service.hostPort]
// does, and the check beside this file holds the pair to the compose file.
func (s Service) containerPort() (int, bool) {
	switch s {
	case Redis7, Redis8, RedisACL, Valkey8, Valkey9:
		return 6379, true
	case RedisCluster1, RedisCluster2, RedisCluster3:
		return s.hostPort()
	case Memcached, Memcached2:
		return 11211, true
	case Etcd36, Etcd37, EtcdC1, EtcdC2, EtcdC3:
		return 2379, true
	case Toxiproxy:
		return 8474, true
	case Bigtable:
		return 8086, true
	case DynamoDB:
		return 8000, true
	case Consul:
		return 8500, true
	case Firestore:
		return 8080, true
	// --- SQL: postgres-base
	case Postgres15, Postgres18:
		return 5432, true
	// --- SQL: mysql-base
	case MySQL84, MariaDB118:
		return 3306, true
	// --- SQL: coverage
	case MySQL9, MariaDB12:
		return 3306, true
	case PgBouncer:
		return 5432, true
	default:
		return 0, false
	}
}

// Enabled reports whether the container stack is meant to be running.
func Enabled() bool { return os.Getenv(EnabledVar) != "" }

// Require skips the test unless the container stack is meant to be running.
//
// Every path to an address goes through here, so a test cannot forget it and
// make an ordinary verify run wait on a container that nobody started.
func Require(tb testing.TB) {
	tb.Helper()
	if !Enabled() {
		tb.Skipf("set %s=1 and start %s to run this", EnabledVar, composeFile)
	}
}

// Address returns the address of a service on this machine, skipping the test
// when the stack is not meant to be up and failing it when the address would
// come from somewhere the rules do not allow.
func Address(tb testing.TB, svc Service) string {
	tb.Helper()
	Require(tb)

	addr, _, err := resolve(svc, os.LookupEnv)
	if err != nil {
		tb.Fatalf("%v", err)
	}
	return addr
}

// Upstream returns the address toxiproxy dials to reach a service.
//
// It is the compose network's own name and port rather than a published one: a
// proxy that reached its backend through the host's published port would take a
// different path from the one the test is measuring, and on a machine where the
// port is not published it would not reach it at all.
func Upstream(tb testing.TB, svc Service) string {
	tb.Helper()
	Require(tb)

	addr, err := resolveUpstream(svc, os.LookupEnv)
	if err != nil {
		tb.Fatalf("%v", err)
	}
	return addr
}

// resolve turns a service into an address, or refuses.
//
// The lookup is a parameter so that the rules can be decided in a test without
// a process-wide environment, which two tests running in parallel would
// otherwise share.
func resolve(svc Service, lookup func(string) (string, bool)) (addr string, src Source, err error) {
	port, ok := svc.hostPort()
	if !ok {
		return "", SourceCompose, noPortError(svc)
	}

	override, found := lookup(svc.AddressVar())
	if !found || override == "" {
		// The compose file publishes on the loopback interface of this
		// machine, which is the only address this package invents.
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), SourceCompose, nil
	}

	if err := checkOverride(svc, override, lookup); err != nil {
		return "", SourceEnvironment, err
	}
	return override, SourceEnvironment, nil
}

// noPortError says why a service has no port, which is one of two different
// things and not one.
func noPortError(svc Service) error {
	if slices.Contains(Services(), svc) {
		return fmt.Errorf("%w: %q is %s", ErrNoListener, string(svc), svc.Placement())
	}
	return fmt.Errorf("%w: %q", ErrNoSuchService, string(svc))
}

// resolveUpstream returns the address by which toxiproxy reaches a service.
func resolveUpstream(svc Service, lookup func(string) (string, bool)) (string, error) {
	if svc.Placement() == PlacementHost {
		return "", fmt.Errorf("%w: %q is %s, so the proxy has no name to dial it by", ErrNotOnTheComposeNetwork, string(svc), svc.Placement())
	}
	port, ok := svc.containerPort()
	if !ok {
		return "", noPortError(svc)
	}
	if override, found := lookup(svc.UpstreamVar()); found && override != "" {
		if _, err := checkShape(svc.UpstreamVar(), override); err != nil {
			return "", err
		}
		return override, nil
	}
	return net.JoinHostPort(string(svc), strconv.Itoa(port)), nil
}

// refuse builds a refusal that names the variable and the fault and never the
// value.
//
// An address an operator types is the one input this package is guaranteed to
// receive from a human, and a human who is reaching for a variable called
// "address" may well paste a connection string with a password in it. An error
// travels into the test output, into a continuous integration record and into
// whatever somebody attaches to a bug report, so a password that reached one of
// those has to be changed. The variable's name is what the reader needs in
// order to look at their own environment, and the value is described rather
// than quoted.
func refuse(variable, fault, value string) error {
	return fmt.Errorf("%w: %s %s; its %d bytes are not shown, because an address may carry a credential",
		ErrForeignAddress, variable, fault, len(value))
}

// checkShape refuses anything that is not a bare host and port, and returns the
// host when it is one.
//
// A URL is refused rather than parsed. This package dials, and net.Dial takes a
// host and a port; accepting a scheme would mean accepting the userinfo that
// comes with one, and the leak this guards against is an address that carries a
// credential onwards into a dial error or into a proxy definition. The wrapped
// error from net.SplitHostPort is deliberately dropped rather than reported: it
// renders the address it was given.
func checkShape(variable, addr string) (string, error) {
	if strings.ContainsAny(addr, "@/") {
		return "", refuse(variable, "is a URL or carries a credential, and an address here is a host and a port", addr)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", refuse(variable, "is not a host and a port", addr)
	}
	if host == "" {
		return "", refuse(variable, "names no host", addr)
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return "", refuse(variable, "has a port that is not a port", addr)
	}
	return host, nil
}

// checkOverride decides whether an operator's address may be used.
//
// A malformed address is refused because a test that dialled it would report a
// connection failure and hide the mistake. An address that is not on this
// machine is refused until the operator has said, in a second variable, that
// the machine it names is theirs: the rule this enforces is that no test
// targets shared infrastructure, and a variable somebody exported months ago in
// a shell profile is not a statement about today's target. No refusal repeats
// the address back, for the reason [refuse] gives.
func checkOverride(svc Service, addr string, lookup func(string) (string, bool)) error {
	host, err := checkShape(svc.AddressVar(), addr)
	if err != nil {
		return err
	}
	if isLocal(host) {
		return nil
	}
	if allowed, _ := lookup(AllowNonLocalVar); allowed != "" {
		return nil
	}
	return refuse(svc.AddressVar(),
		"names a host that is not on this machine; set "+AllowNonLocalVar+" to take responsibility for it", addr)
}

// isLocal reports whether a host is certainly this machine.
//
// The literal loopback addresses are certain. The name localhost is accepted
// too, because that is what the compose file publishes to and what an operator
// types; a resolver that has been taught to send it elsewhere is a machine on
// which nothing can be tested, and no check here would survive it.
func isLocal(host string) bool {
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return ip.IsLoopback() || ip.IsUnspecified()
}

// Reachable dials a service and reports what came back, so that a suite can say
// the stack is not up rather than reporting eight separate driver failures.
func Reachable(ctx context.Context, addr string) error {
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("integration: dialling %s: %w", addr, err)
	}
	return conn.Close()
}
