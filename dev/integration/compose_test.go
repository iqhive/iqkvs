package integration

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// published is one "host:container" mapping of the compose file.
type published struct {
	host      int
	container int
}

// The three places the same port numbers are written: the switch in this
// package, the compose file that actually publishes them, and the table in the
// README that an operator reads. This file reconciles the three. The fourth is
// the makefile, which is what puts an address in front of a driver suite, and
// makefile_test.go reconciles that one against the switch here.
//
// The switch stays hand-written for the reason its own comment gives, that a
// parser would make this package agree with a mistake in the file. Reading the
// file in a test is the opposite arrangement: a disagreement stops a run and
// names itself, so whoever edited one of the three is told about the other two
// instead of discovering months later that the harness dials a port nothing
// listens on.

// composed is what the compose file says about one service.
//
// Three fields rather than a list of mappings, because the file describes three
// different arrangements and a reader of a failure needs to know which one it
// is looking at: a published port is a pair of numbers the file maps, a port on
// this machine's own namespace is one number inside a command, and a one-shot
// has neither.
type composed struct {
	// published is the file's ports list, host port to container port.
	published []published
	// hostNetwork is the file's network_mode: host.
	hostNetwork bool
	// commanded are the ports named by a --port argument of the service's
	// command, which is where a host-networked service states the one number
	// it binds.
	commanded []int
	// profiles are the compose profiles the service belongs to. A service in
	// a profile starts only when the profile is named, as the SQL engines
	// start only under --profile sql; one in none starts with the stack.
	profiles []string
}

// composeServices returns what the compose file says, service by service.
func composeServices(tb testing.TB) map[string]composed {
	tb.Helper()

	path := filepath.Base(composeFile)
	content, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("reading %s: %v", composeFile, err)
	}
	services := parseCompose(tb, string(content))
	if len(services) == 0 {
		tb.Fatalf("%s defines no services, so this test is reading the wrong file", composeFile)
	}
	return services
}

// parseCompose reads a compose file's services from its text.
func parseCompose(tb testing.TB, content string) map[string]composed {
	tb.Helper()

	services := map[string]composed{}
	var service string
	inServices := false
	// The previous list item, so that the number after a --port argument is
	// recognised as its value. The command is a block list of one token per
	// line, which is the form the file uses for every service whose port is in
	// its command.
	previous := ""

	for line := range strings.SplitSeq(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))

		switch {
		case indent == 0:
			inServices = trimmed == "services:"
			service = ""
			previous = ""
		case inServices && indent == 2 && strings.HasSuffix(trimmed, ":"):
			service = strings.TrimSuffix(trimmed, ":")
			previous = ""
			if _, seen := services[service]; !seen {
				services[service] = composed{}
			}
		case inServices && service == "":
			// A line inside services that belongs to no service yet, which the
			// file does not have and which nothing here should invent.
		case strings.HasPrefix(trimmed, "ports:"):
			entry := services[service]
			entry.published = append(entry.published, parseMappings(tb, service, strings.TrimPrefix(trimmed, "ports:"))...)
			services[service] = entry
		case trimmed == "network_mode: host":
			entry := services[service]
			entry.hostNetwork = true
			services[service] = entry
		case strings.HasPrefix(trimmed, "profiles:"):
			entry := services[service]
			entry.profiles = append(entry.profiles, parseList(tb, service, strings.TrimPrefix(trimmed, "profiles:"))...)
			services[service] = entry
		case strings.HasPrefix(trimmed, "- "):
			item := strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "- ")), `"'`)
			if previous == "--port" {
				port, convErr := strconv.Atoi(item)
				switch {
				case convErr != nil:
					tb.Errorf("%s names --port %q in its command, which is not a number", service, item)
				default:
					entry := services[service]
					entry.commanded = append(entry.commanded, port)
					services[service] = entry
				}
			}
			previous = item
		default:
			previous = ""
		}
	}

	return services
}

// parseList reads the inline list form the compose file uses for a profiles
// entry, ["sql"], which is the only form it uses: a block list would parse to
// nothing here, and a service in a profile would then read as one that starts
// with the stack, which the test of the profiles shape fails on.
func parseList(tb testing.TB, service, list string) []string {
	tb.Helper()

	list = strings.TrimSpace(list)
	if !strings.HasPrefix(list, "[") || !strings.HasSuffix(list, "]") {
		tb.Errorf("%s lists its profiles as %q, not in the inline form [\"name\"] this file uses", service, list)
		return nil
	}
	var out []string
	for item := range strings.SplitSeq(strings.TrimSuffix(strings.TrimPrefix(list, "["), "]"), ",") {
		if item = strings.Trim(strings.TrimSpace(item), `"'`); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// parseMappings reads the inline list form the compose file uses for a ports
// entry, which is the only form it uses: a block list would parse to nothing
// here and the service would then appear to publish no port, which fails rather
// than passes.
func parseMappings(tb testing.TB, service, list string) []published {
	tb.Helper()

	list = strings.TrimSpace(list)
	list = strings.TrimPrefix(list, "[")
	list = strings.TrimSuffix(list, "]")

	var out []published
	for item := range strings.SplitSeq(list, ",") {
		item = strings.Trim(strings.TrimSpace(item), `"'`)
		if item == "" {
			continue
		}
		host, container, ok := strings.Cut(item, ":")
		if !ok {
			tb.Errorf("%s publishes %q, which is not a host port mapped to a container port", service, item)
			continue
		}
		h, hErr := strconv.Atoi(host)
		c, cErr := strconv.Atoi(container)
		if hErr != nil || cErr != nil {
			tb.Errorf("%s publishes %q, whose numbers do not parse", service, item)
			continue
		}
		out = append(out, published{host: h, container: c})
	}
	return out
}

// composePorts returns only what the compose file publishes, which is what the
// proxy reconciliation needs and all it needs.
func composePorts(tb testing.TB) map[string][]published {
	tb.Helper()

	ports := map[string][]published{}
	for name, entry := range composeServices(tb) {
		ports[name] = entry.published
	}
	return ports
}

func TestEveryServiceHasTheComposeFilesPorts(t *testing.T) {
	defined := composeServices(t)

	hostPorts := map[int]Service{}
	for _, svc := range Services() {
		entry, named := defined[string(svc)]
		if !named {
			t.Errorf("%s is not a service in %s", svc, composeFile)
			continue
		}

		if host, ok := svc.hostPort(); ok {
			if other, clash := hostPorts[host]; clash {
				t.Errorf("%s and %s both answer on %d of this machine, so one of them is unreachable", svc, other, host)
			}
			hostPorts[host] = svc
		}

		switch svc.Placement() {
		case PlacementPublished:
			checkPublished(t, svc, entry)
		case PlacementHost:
			checkOnTheHostsNamespace(t, svc, entry)
		case PlacementNone:
			checkNoListener(t, svc, entry)
		default:
			t.Errorf("%s has the placement %v, which nothing here knows how to check", svc, svc.Placement())
		}
	}

	// The other direction, so that a backend somebody adds to the stack gets a
	// name here rather than being reachable only by whoever wrote the file.
	for service := range defined {
		if !slices.Contains(Services(), Service(service)) {
			t.Errorf("%s defines %s and this package has no name for it", composeFile, service)
		}
	}
}

// checkPublished holds a service on the compose network to the mapping the file
// publishes for it.
func checkPublished(tb testing.TB, svc Service, entry composed) {
	tb.Helper()

	if entry.hostNetwork {
		tb.Errorf("%s runs on this machine's own network namespace in %s and this package has it %s",
			svc, composeFile, PlacementPublished)
		return
	}

	host, ok := svc.hostPort()
	if !ok {
		tb.Errorf("%s has no port on this machine, so a test cannot reach it", svc)
		return
	}
	container, ok := svc.containerPort()
	if !ok {
		tb.Errorf("%s has no port inside the compose network, so a proxy cannot reach it", svc)
		return
	}
	if host == container {
		tb.Errorf("%s publishes %d as its own %d, and a published port is a mapping between two numbers", svc, host, container)
	}
	if !slices.Contains(entry.published, published{host: host, container: container}) {
		tb.Errorf("this package dials %s on %d for its %d, and %s publishes %v",
			svc, host, container, composeFile, entry.published)
	}
}

// checkOnTheHostsNamespace holds a service sharing this machine's namespace to
// the one number it binds.
//
// The number is in the service's command, because there is no ports list to put
// it in, and a published port would be a mapping from this machine to itself.
// Both of those are checked rather than assumed: a ports list on such a service
// is a line the runtime ignores, and it is exactly the line somebody adds when
// they have not read why the service is arranged this way.
func checkOnTheHostsNamespace(tb testing.TB, svc Service, entry composed) {
	tb.Helper()

	if !entry.hostNetwork {
		tb.Errorf("this package has %s %s and %s does not put it there", svc, PlacementHost, composeFile)
		return
	}
	if len(entry.published) > 0 {
		tb.Errorf("%s is %s and %s publishes %v for it, which the runtime ignores",
			svc, PlacementHost, composeFile, entry.published)
	}

	host, ok := svc.hostPort()
	if !ok {
		tb.Errorf("%s has no port on this machine, so a test cannot reach it", svc)
		return
	}
	container, ok := svc.containerPort()
	if !ok {
		tb.Errorf("%s has no port at all, and it is %s", svc, PlacementHost)
		return
	}
	if host != container {
		tb.Errorf("%s is %s, where the two numbers are one, and this package has %d and %d",
			svc, PlacementHost, host, container)
	}
	if !slices.Contains(entry.commanded, host) {
		tb.Errorf("this package dials %s on %d and its command in %s binds %v",
			svc, host, composeFile, entry.commanded)
	}
}

// checkNoListener holds a one-shot to having no port anywhere.
//
// A number that appeared for it in any of the three places would be a number
// nothing listens on, and a test that dialled it would report a connection
// failure that reads exactly like a backend being down.
func checkNoListener(tb testing.TB, svc Service, entry composed) {
	tb.Helper()

	if port, ok := svc.hostPort(); ok {
		tb.Errorf("%s is %s and this package dials it on %d", svc, PlacementNone, port)
	}
	if port, ok := svc.containerPort(); ok {
		tb.Errorf("%s is %s and this package gives a proxy %d to reach it by", svc, PlacementNone, port)
	}
	if len(entry.published) > 0 {
		tb.Errorf("%s is %s and %s publishes %v for it", svc, PlacementNone, composeFile, entry.published)
	}
}

// The proxy listeners are the same numbers in the same file, and they are the
// ones a wire fault run dials, so the same reconciliation applies to them.
func TestProxyPortsAreThePublishedOnes(t *testing.T) {
	ports := ProxyPorts()
	if len(ports) == 0 {
		t.Fatal("no proxy listener is published, so nothing can be proxied")
	}

	hosts := map[int]bool{}
	for _, port := range ports {
		if port.Host == port.Container {
			t.Errorf("the published port %d is the container's own, which the compose file maps", port.Host)
		}
		if hosts[port.Host] {
			t.Errorf("%d is published twice", port.Host)
		}
		hosts[port.Host] = true

		for _, svc := range Services() {
			if p, ok := svc.hostPort(); ok && p == port.Host {
				t.Errorf("the proxy listener %d is also %s's published port", port.Host, svc)
			}
		}
	}

	// Everything toxiproxy publishes except the control API is a proxy
	// listener, and this package must know all of them: one it does not know is
	// a listener nobody can use, and one it claims and the file does not
	// publish is a test that hangs on a port nothing forwards.
	api, _ := Toxiproxy.hostPort()
	var listeners []ProxyPort
	for _, mapping := range composePorts(t)[string(Toxiproxy)] {
		if mapping.host == api {
			continue
		}
		listeners = append(listeners, ProxyPort{Host: mapping.host, Container: mapping.container})
	}

	sort := func(p []ProxyPort) { slices.SortFunc(p, func(a, b ProxyPort) int { return a.Host - b.Host }) }
	sort(listeners)
	declared := ProxyPorts()
	sort(declared)
	if !slices.Equal(listeners, declared) {
		t.Errorf("%s publishes the proxy listeners %v and this package uses %v", composeFile, listeners, declared)
	}
}

// The README's table is what an operator reads before starting anything, so a
// number that is wrong there costs somebody an afternoon even when every test
// passes.
//
// Row by row, and not one set of numbers against another. The mistake an
// operator actually meets is a port on the wrong row, because the table is
// edited by hand when a service is added and the rows move; two sets of
// integers are equal whether or not the rows are the ones they came from, so
// that comparison would pass on the very edit it exists to catch.
func TestTheReadmesPortTableIsThePublishedOne(t *testing.T) {
	documented := readmePortTable(t)

	for _, svc := range Services() {
		listed, described := documented[svc]
		if !described {
			t.Errorf("the README's table has no row for %s, which this package dials", svc)
			continue
		}
		if want := publishedPorts(svc); !slices.Equal(listed, want) {
			t.Errorf("the README's row for %s lists %v and this package dials %v", svc, listed, want)
		}
	}
}

// publishedPorts returns every port on this machine that reaches a service,
// which is one for most of them, four for the fault injector, its control API
// and the three listeners a proxied run dials, and none at all for the one-shot
// that joins the cluster and exits.
func publishedPorts(svc Service) []int {
	var out []int
	if port, ok := svc.hostPort(); ok {
		out = append(out, port)
	}
	if svc == Toxiproxy {
		for _, port := range ProxyPorts() {
			out = append(out, port.Host)
		}
	}
	slices.Sort(out)
	return out
}

// readmePortTable reads the README's table as what it claims to be, a statement
// about each service.
//
// A row naming nothing this package knows is a failure rather than a row to
// pass over: silently ignoring it is how a table keeps a line for a service
// somebody removed, which is the same afternoon lost in the other direction.
func readmePortTable(tb testing.TB) map[Service][]int {
	tb.Helper()

	content, err := os.ReadFile("README.md")
	if err != nil {
		tb.Fatalf("reading the README: %v", err)
	}

	table := map[Service][]int{}
	inTable := false
	rows := 0
	for line := range strings.SplitSeq(string(content), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			inTable = trimmed == "## Ports"
			continue
		}
		if !inTable || !strings.HasPrefix(trimmed, "|") {
			continue
		}
		cells := strings.Split(strings.Trim(trimmed, "|"), "|")
		if len(cells) < 2 || strings.Contains(cells[1], "---") {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cells[0]), "Service") || ruleRow(cells) {
			continue
		}
		rows++

		svc, named := serviceNamed(cells[0])
		if !named {
			tb.Errorf("the README's table has a row for %q and this package has no service of that name",
				strings.TrimSpace(cells[0]))
			continue
		}
		ports := portsIn(cells[1])
		slices.Sort(ports)
		table[svc] = append(table[svc], ports...)
	}

	if rows == 0 {
		tb.Fatal("the README has no port table under a Ports heading, so this test is reading the wrong thing")
	}
	return table
}

// ruleRow reports a row of dashes, the separator that opens a block of rows a
// group adds, as the conformance mapping documents use: it describes no
// service and is passed over.
func ruleRow(cells []string) bool {
	for _, cell := range cells {
		if strings.TrimSpace(cell) != "-" {
			return false
		}
	}
	return len(cells) > 0
}

// serviceNamed turns the label in the README's first column into the service it
// describes.
//
// The label is prose with a version in it and the service name is what the
// compose file calls the container, so the two are matched by what they have in
// common: the letters and digits of the name, in order, at the front of the
// label. Nothing here invents a service for a label it cannot place.
//
// Where two names are both prefixes of one label the longer wins, and that is
// not a tie-break but the answer: the stack has a memcached and a memcached2,
// so every label for the second begins with the name of the first, and taking
// the shorter one would file the second server's row under the first and
// compare each of them with the other's ports. A label that two names of the
// same length fit is a label nobody can place, and it fails rather than
// choosing.
func serviceNamed(label string) (Service, bool) {
	squashed := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return -1
	}, strings.ToLower(label))

	var found Service
	matches := 0
	for _, svc := range Services() {
		if !strings.HasPrefix(squashed, string(svc)) {
			continue
		}
		switch {
		case len(svc) > len(found):
			found, matches = svc, 1
		case len(svc) == len(found):
			matches++
		}
	}
	return found, matches == 1
}

// portsIn reads the numbers out of one cell of the README's table, treating a
// hyphenated pair as the run of ports it describes, which is how the three
// proxy listeners are written there.
func portsIn(cell string) []int {
	var out []int
	for _, field := range strings.FieldsFunc(cell, func(r rune) bool {
		return r != '-' && (r < '0' || r > '9')
	}) {
		if low, high, ok := strings.Cut(field, "-"); ok {
			first, firstErr := strconv.Atoi(low)
			last, lastErr := strconv.Atoi(high)
			if firstErr != nil || lastErr != nil || last < first {
				continue
			}
			for port := first; port <= last; port++ {
				out = append(out, port)
			}
			continue
		}
		if port, err := strconv.Atoi(field); err == nil {
			out = append(out, port)
		}
	}
	return out
}

// The reconciliation is three checks that each pass today, and a check nobody
// has seen fail is a check nobody has read.
//
// Each row below is the edit somebody would actually make: a ports list added
// to a service that shares this machine's namespace, because that is what a
// reader does who has not read why it does not have one; a command whose port
// was changed without the switch here being changed with it; a one-shot given a
// port; and a service whose placement in this package and in the file no longer
// agree. The subject is the check rather than the file, because the file is
// what the other three agents are editing and a test that rewrote it would be
// editing their work.
func TestTheComposeReconciliationCanFail(t *testing.T) {
	for _, row := range []struct {
		name  string
		check func(testing.TB, Service, composed)
		svc   Service
		entry composed
		says  string
	}{
		{
			name:  "a host networked service given a ports list",
			check: checkOnTheHostsNamespace,
			svc:   RedisCluster1,
			entry: composed{hostNetwork: true, commanded: []int{16384}, published: []published{{host: 16384, container: 16384}}},
			says:  "which the runtime ignores",
		},
		{
			name:  "a host networked service whose command binds another port",
			check: checkOnTheHostsNamespace,
			svc:   RedisCluster1,
			entry: composed{hostNetwork: true, commanded: []int{16389}},
			says:  "its command in " + composeFile + " binds",
		},
		{
			name:  "a host networked service the file no longer puts there",
			check: checkOnTheHostsNamespace,
			svc:   RedisCluster2,
			entry: composed{commanded: []int{16385}},
			says:  "does not put it there",
		},
		{
			name:  "a one-shot given a port to dial",
			check: checkNoListener,
			svc:   Redis7,
			entry: composed{},
			says:  "and this package dials it on",
		},
		{
			name:  "a published service moved onto this machine's namespace",
			check: checkPublished,
			svc:   Redis7,
			entry: composed{hostNetwork: true},
			says:  "and this package has it",
		},
		{
			name:  "a published service whose mapping changed",
			check: checkPublished,
			svc:   Redis7,
			entry: composed{published: []published{{host: 16399, container: 6379}}},
			says:  "and " + composeFile + " publishes",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			recorder := &recorderTB{TB: t}
			recorder.run(func() { row.check(recorder, row.svc, row.entry) })
			if !recorder.saw(row.says) {
				t.Errorf("the check reported %v and none of it says %q", recorder.reported(), row.says)
			}
		})
	}
}

// The parser is the half of the reconciliation that reads, and a parser that
// read nothing would report every service as publishing no port, which the
// checks above would then agree with for the services that publish none.
//
// So it is held to what the file says about one service of each shape: a
// published mapping, a port inside a command with nothing published, and a
// service with neither.
func TestTheComposeParserReadsEachShape(t *testing.T) {
	defined := composeServices(t)

	published, ok := defined[string(Redis7)]
	if !ok || len(published.published) == 0 || published.hostNetwork {
		t.Errorf("%s reads as %+v and it publishes a port on the compose network", Redis7, published)
	}

	onTheHost, ok := defined[string(RedisCluster1)]
	if !ok || !onTheHost.hostNetwork || len(onTheHost.commanded) == 0 || len(onTheHost.published) > 0 {
		t.Errorf("%s reads as %+v and it binds a port of this machine with nothing published", RedisCluster1, onTheHost)
	}

	oneShot, ok := defined[string(RedisClusterInit)]
	if !ok || len(oneShot.published) > 0 || len(oneShot.commanded) > 0 {
		t.Errorf("%s reads as %+v and it has no listener at all", RedisClusterInit, oneShot)
	}
}

// The parser learns the profiles key for the SQL engines, which run only
// under the compose profile sql. Until a group adds the first such service
// the file has none, so the shape is held on a fragment written the way the
// file writes a service.
func TestTheComposeParserReadsProfiles(t *testing.T) {
	const fragment = `name: fragment

services:
  postgres18:
    image: postgres@sha256:0000
    profiles: ["sql"]
    ports: ["25418:5432"]

  redis7:
    image: redis@sha256:0000
    ports: ["16379:6379"]
`
	defined := parseCompose(t, fragment)
	inProfile, ok := defined["postgres18"]
	if !ok || !slices.Equal(inProfile.profiles, []string{"sql"}) ||
		!slices.Equal(inProfile.published, []published{{host: 25418, container: 5432}}) {
		t.Errorf("a service in the sql profile reads as %+v", inProfile)
	}
	if plain := defined["redis7"]; len(plain.profiles) != 0 {
		t.Errorf("a service in no profile reads as %+v", plain)
	}

	recorder := &recorderTB{TB: t}
	recorder.run(func() { parseCompose(recorder, "services:\n  x:\n    profiles:\n      - sql\n") })
	if !recorder.saw("inline form") {
		t.Errorf("a block list of profiles was read silently: %v", recorder.reported())
	}
}
