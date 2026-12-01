package integration

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// none is a lookup that finds nothing, which is the ordinary case: the compose
// file is the source and no variable overrides it.
func none(string) (string, bool) { return "", false }

// env builds a lookup over a map, so that two tests can disagree about the
// environment without sharing the process's.
func env(vars map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := vars[name]
		return value, ok
	}
}

func TestResolveTakesTheComposePort(t *testing.T) {
	addr, src, err := resolve(Redis7, none)
	if err != nil {
		t.Fatalf("resolving the compose default failed: %v", err)
	}
	if src != SourceCompose {
		t.Errorf("the address came from %v and the compose file was the only source", src)
	}
	want := net.JoinHostPort("127.0.0.1", strconv.Itoa(16379))
	if addr != want {
		t.Errorf("the address is %q and the compose file publishes %q", addr, want)
	}
}

func TestResolveTakesAnExplicitVariable(t *testing.T) {
	addr, src, err := resolve(Redis8, env(map[string]string{
		Redis8.AddressVar(): "127.0.0.1:7777",
	}))
	if err != nil {
		t.Fatalf("an explicit loopback address was refused: %v", err)
	}
	if src != SourceEnvironment {
		t.Errorf("the address came from %v and a variable supplied it", src)
	}
	if addr != "127.0.0.1:7777" {
		t.Errorf("the address is %q and the variable said 127.0.0.1:7777", addr)
	}
}

// The rule the README states, as the check it becomes: an address comes from
// the compose file or from a variable an operator set, and every other address
// is refused rather than dialled.
func TestResolveRefusesAnAddressFromNeitherSource(t *testing.T) {
	cases := []struct {
		name   string
		svc    Service
		lookup func(string) (string, bool)
		want   error
	}{
		{
			name:   "a service the compose file does not define",
			svc:    Service("redis9"),
			lookup: none,
			want:   ErrNoSuchService,
		},
		{
			name:   "an address that is not a host and a port",
			svc:    Redis7,
			lookup: env(map[string]string{Redis7.AddressVar(): "redis.example.com"}),
			want:   ErrForeignAddress,
		},
		{
			name:   "an address whose port is not a port",
			svc:    Redis7,
			lookup: env(map[string]string{Redis7.AddressVar(): "127.0.0.1:sixteen"}),
			want:   ErrForeignAddress,
		},
		{
			name:   "an address with no host in it",
			svc:    Redis7,
			lookup: env(map[string]string{Redis7.AddressVar(): ":16379"}),
			want:   ErrForeignAddress,
		},
		{
			name:   "a host that is somebody else's machine",
			svc:    Redis7,
			lookup: env(map[string]string{Redis7.AddressVar(): "redis.production.example.com:6379"}),
			want:   ErrForeignAddress,
		},
		{
			name:   "an address on this network but not this machine",
			svc:    Redis7,
			lookup: env(map[string]string{Redis7.AddressVar(): "10.0.0.7:6379"}),
			want:   ErrForeignAddress,
		},
		{
			// The other half of the guard that refuses a URL, driven with the
			// opt-in set so that the rule about somebody else's machine cannot
			// be what refuses it. A scheme-less URL splits into a host and a
			// port like anything else, and this package dials rather than
			// parses, so the path and the userinfo that come with a URL have to
			// be turned away at the door.
			name: "a URL the operator has taken responsibility for",
			svc:  Redis7,
			lookup: env(map[string]string{
				Redis7.AddressVar(): "//127.0.0.1:6379",
				AllowNonLocalVar:    "1",
			}),
			want: ErrForeignAddress,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			addr, _, err := resolve(c.svc, c.lookup)
			if err == nil {
				t.Fatalf("the address %q was accepted", addr)
			}
			if !errors.Is(err, c.want) {
				t.Errorf("the refusal is %v and %v was expected", err, c.want)
			}
			if addr != "" {
				t.Errorf("a refused resolution still returned %q", addr)
			}
		})
	}
}

// The rule this repository has no exception for, held to the one input this
// package takes from a human. An operator reaching for a variable called
// "address" may paste a connection string, and a refusal that quoted it back
// would put the password into the test output, into the continuous integration
// record and into whatever anybody attaches to a report of the failure.
//
// Both variables are driven, because the refusal was written twice.
func TestARefusalNeverRepeatsTheAddressItRefused(t *testing.T) {
	const password = "sup3rs3cret"

	values := []string{
		"redis://admin:" + password + "@redis.example.com:6379",
		"rediss://:" + password + "@127.0.0.1:6379",
		"admin:" + password + "@10.0.0.7:6379",
		"127.0.0.1:" + password,
		password,
		// The row that the guard on userinfo is the only thing to refuse. Every
		// value above it is turned away by the shape check whatever else is in
		// place: the first three have too many colons for a host and a port,
		// the fourth has a port that is not a number, and the last is not a
		// host and a port at all. This one splits cleanly into a host called
		// <secret>@127.0.0.1 and a port, and the opt-in below has already
		// answered the question about whose machine it is, so with the guard
		// gone it is accepted and the password travels into a proxy definition
		// and into the resolver's own error, which renders the name it was
		// asked to look up.
		password + "@127.0.0.1:6379",
	}

	// A value that is a bare word and a port is deliberately absent: that is a
	// host and a port, this package cannot tell such a host from a password,
	// and an address it accepted is one the operator declared as a target and
	// which a dial failure has to be able to name.

	for _, value := range values {
		// The value is not in the subtest's name either: a name is printed on
		// every run, passing or failing.
		t.Run(strconv.Itoa(len(value))+" bytes", func(t *testing.T) {
			vars := map[string]string{
				Redis7.AddressVar():  value,
				Redis7.UpstreamVar(): value,
				AllowNonLocalVar:     "1",
			}

			addr, _, err := resolve(Redis7, env(vars))
			if err == nil {
				t.Fatalf("an address carrying a credential was accepted (%d bytes)", len(addr))
			}
			kvtest.AssertNoSecret(t, err, password, value)

			upstream, err := resolveUpstream(Redis7, env(vars))
			if err == nil {
				t.Fatalf("an upstream carrying a credential was accepted (%d bytes)", len(upstream))
			}
			kvtest.AssertNoSecret(t, err, password, value)
		})
	}
}

// The opt-out for a non-local address does not open a way back in: an operator
// who has taken responsibility for another machine still gets no credential in
// the refusal, and still cannot hand this package a URL.
func TestTakingResponsibilityDoesNotAdmitAUrl(t *testing.T) {
	const token = "t0k3n-in-a-url"
	vars := map[string]string{
		Redis7.AddressVar(): "redis://user:" + token + "@10.0.0.7:6379",
		AllowNonLocalVar:    "1",
	}

	_, _, err := resolve(Redis7, env(vars))
	if err == nil {
		t.Fatal("a URL was accepted as an address because the operator had opted in")
	}
	if !errors.Is(err, ErrForeignAddress) {
		t.Errorf("the refusal is %v", err)
	}
	kvtest.AssertNoSecret(t, err, token)
}

// The other half of the same rule: an operator who says plainly that the
// machine is theirs gets to use it, because the rule is about nobody pointing a
// test at shared infrastructure by accident and not about forbidding a second
// machine.
func TestResolveAcceptsANonLocalAddressOnlyWhenTheOperatorSaysSo(t *testing.T) {
	vars := map[string]string{Redis7.AddressVar(): "10.0.0.7:6379"}
	if _, _, err := resolve(Redis7, env(vars)); err == nil {
		t.Fatal("an address off this machine was accepted without the operator saying so")
	}

	vars[AllowNonLocalVar] = "1"
	addr, src, err := resolve(Redis7, env(vars))
	if err != nil {
		t.Fatalf("the operator's own address was refused: %v", err)
	}
	if addr != "10.0.0.7:6379" || src != SourceEnvironment {
		t.Errorf("the address is %q from %v", addr, src)
	}
}

func TestIsLocalKnowsWhatIsOnThisMachine(t *testing.T) {
	local := []string{"127.0.0.1", "127.0.0.53", "::1", "localhost", "0.0.0.0"}
	for _, host := range local {
		if !isLocal(host) {
			t.Errorf("%q was taken for another machine", host)
		}
	}
	elsewhere := []string{"10.0.0.7", "192.168.1.10", "redis.example.com", "localhost.example.com", ""}
	for _, host := range elsewhere {
		if isLocal(host) {
			t.Errorf("%q was taken for this machine", host)
		}
	}
}

func TestResolveUpstreamUsesTheComposeNetwork(t *testing.T) {
	addr, err := resolveUpstream(Redis7, none)
	if err != nil {
		t.Fatalf("the upstream address was refused: %v", err)
	}
	if addr != "redis7:6379" {
		t.Errorf("the upstream is %q and the compose network names it redis7:6379", addr)
	}

	if _, err := resolveUpstream(Service("nothing"), none); !errors.Is(err, ErrNoSuchService) {
		t.Errorf("an unknown service resolved upstream to %v", err)
	}
	if _, err := resolveUpstream(Redis7, env(map[string]string{Redis7.UpstreamVar(): "not-a-host"})); !errors.Is(err, ErrForeignAddress) {
		t.Errorf("a malformed upstream was accepted: %v", err)
	}
}

// The skip is what keeps an ordinary verify run from waiting on a container,
// and it is in the path to an address so that a test cannot omit it.
func TestRequireSkipsUnlessTheStackIsMeantToBeUp(t *testing.T) {
	t.Setenv(EnabledVar, "")
	if Enabled() {
		t.Fatal("the stack is reported as up with the variable empty")
	}
	quiet := &recorderTB{TB: t}
	quiet.run(func() { Require(quiet) })
	if !quiet.skipped() {
		t.Error("a test was allowed to proceed with no container stack")
	}

	t.Setenv(EnabledVar, "1")
	if !Enabled() {
		t.Fatal("the stack is reported as down with the variable set")
	}
	running := &recorderTB{TB: t}
	running.run(func() { Require(running) })
	if running.skipped() {
		t.Error("a test was skipped although the stack is meant to be up")
	}
}

// With the stack up, every service the README names answers, except the
// emulator no driver of this phase opens and the one-shot that has no listener
// at all. With it down this skips, which is the property that lets verify run.
//
// A backend whose driver variable the run exports empty is skipped too: that
// is how the makefile lets an operator with no server for a suite run the rest
// of the table, and how the integration workflows leave out the SQL engines,
// which only the compose profile sql starts and integration-sql runs. Dialling
// them anyway failed every integration run from the SQL drivers' merge on.
func TestEveryServiceIsReachable(t *testing.T) {
	Require(t)

	ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
	defer cancel()

	absent := map[Service]string{}
	for _, d := range backendDefaults() {
		if v, set := os.LookupEnv(d.variable); set && v == "" {
			for _, svc := range d.services {
				absent[svc] = d.variable
			}
		}
	}

	for _, svc := range Services() {
		if svc == Bigtable {
			continue
		}
		if svc.Placement() == PlacementNone {
			// It joins the cluster and exits, so there is nothing to dial and
			// the node checks below are what say the joining worked.
			continue
		}
		t.Run(string(svc), func(t *testing.T) {
			if variable, ok := absent[svc]; ok {
				t.Skipf("%s is exported empty, so this run has no %s", variable, svc)
			}
			if err := Reachable(ctx, Address(t, svc)); err != nil {
				t.Errorf("%v", err)
			}
		})
	}
}

// A service with no listener has no address, and asking for one is a mistake
// worth a message that says which mistake it is.
func TestAServiceWithNoListenerHasNoAddress(t *testing.T) {
	if _, _, err := resolve(RedisClusterInit, none); !errors.Is(err, ErrNoListener) {
		t.Errorf("resolving a one-shot gave %v, and it has no listener", err)
	}
	if _, err := resolveUpstream(RedisClusterInit, none); !errors.Is(err, ErrNoListener) {
		t.Errorf("resolving a one-shot upstream gave %v, and it has no listener", err)
	}
	if _, _, err := resolve(Service("redis9"), none); !errors.Is(err, ErrNoSuchService) {
		t.Errorf("resolving a name nobody defined gave %v", err)
	}
}

// The fault injector dials its upstream from the compose network, so a service
// that is not on that network cannot be proxied, and the refusal says so rather
// than handing back an address that resolves to nothing.
func TestAHostNetworkedServiceCannotBeProxied(t *testing.T) {
	for _, svc := range []Service{RedisCluster1, RedisCluster2, RedisCluster3} {
		if _, err := resolveUpstream(svc, none); !errors.Is(err, ErrNotOnTheComposeNetwork) {
			t.Errorf("%s resolved upstream to %v, and it is %s", svc, err, svc.Placement())
		}
		// It is still reachable from this machine, which is the whole point of
		// the arrangement.
		addr, _, err := resolve(svc, none)
		if err != nil {
			t.Errorf("%s has no address on this machine: %v", svc, err)
			continue
		}
		port, _ := svc.hostPort()
		if want := net.JoinHostPort("127.0.0.1", strconv.Itoa(port)); addr != want {
			t.Errorf("%s resolves to %q and the compose file binds %q", svc, addr, want)
		}
	}
}
