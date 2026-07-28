package redisdrivers

import (
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	goredisclient "github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
)

// noteConfiguration is one way of opening the two drivers, named, so that what
// each of them publishes under it is inside the comparison rather than outside
// it.
//
// The type is the fix for the third route a reader took round the note
// comparison, and the route is worth stating because it was not a contrived
// one. The comparison opened both drivers through a single configuration that
// set neither Config.AllowFlush nor Config.ClientSideCacheTTL, so every note
// either driver publishes only under some other configuration was outside the
// comparison entirely. The reader moved a fact about the server into
// driver/goredis's AllowFlush-conditional note and the whole package printed
// ok; and driver/redis had all along published a note under
// ClientSideCacheTTL that driver/goredis has no counterpart for, which was in
// neither the divergence list nor the note exemptions because nothing had ever
// opened a store that published it.
//
// So a configuration is a row here, and the two things that keep the list from
// going hollow are [Moves] and [Options]. Moves records which drivers' notes
// the configuration actually changes, so a configuration that stopped changing
// anything is a failure rather than a row nobody reads, and a note added under
// a configuration that is meant to add none is a failure that names the note.
// Options names the Config fields the row sets, so that every field of either
// driver's Config is either opened at one value here, left at the value the
// plain configuration gives it, or written down as one this comparison does not
// reach.
//
// Named is what that amounts to, and it is worth reading as less than
// exercised. A row opens its field at one value, which for a bool is the other
// of the two it has and for everything else is one of many;
// [optionsOpenedAtOneValue] says for each of those which value is opened and
// what the rest of the range would decide. And a row moves its own fields and no
// other, so a note published only where two options are set together is
// published under no row here. Both of those are gaps a reader has already
// walked through, and [TestEveryConfigurationOptionIsNamed] says what would
// close them.
type noteConfiguration struct {
	// Name is what a failure is reported under and what names the subtest.
	Name string
	// Why is what a reader needs in order to agree that the configuration is
	// worth opening, which is a statement of what it publishes that the plain
	// one does not.
	Why string
	// Options are the Config fields this configuration sets away from the value
	// the plain configuration leaves them at. A field named here is a field
	// somebody has looked at.
	Options []string
	// Moves are the drivers whose notes this configuration changes, compared
	// with the plain one. It is a record rather than a tolerance: the
	// comparison computes the same thing and fails when the two disagree, in
	// either direction.
	Moves []string
	// Diverges are the descriptor fields beyond [permittedDivergences] that
	// this configuration legitimately moves, with a reason each, because a
	// configuration only one of the two drivers can express is a configuration
	// in which some field is allowed to differ.
	Diverges []divergence
	// Needs is what the row needs of the server rather than of the driver, or
	// empty when any Redis will do. A deployment that has not got it skips the
	// row and says so, rather than running something else under its name.
	Needs string
	// open builds both stores and returns what each says about the server.
	open func(tb testing.TB, on backend) (first, second iqkvs.Descriptor)
}

// plainConfiguration is the name of the row every other row is measured
// against, and the one the rest of this package opens.
const plainConfiguration = "Plain"

// noteConfigurations is the matrix the descriptor comparison walks.
//
// Reading it as a list of features misses the point. It is a list of the ways
// the two drivers can be asked the same question, chosen so that between them
// they reach every note either driver has a branch for: both eviction policies
// the probe reads, the two options that add a note, the two that take the
// probe's note away, the deployment shape, and the constructor that borrows a
// client rather than building one. The rows that change nothing are here for
// the same reason as the rows that change something, because a row that records
// "this option adds no note" is what fails when somebody adds one.
//
// It is a function rather than a variable because a package-level slice is
// package-level state, and a test that appended to it would change what every
// later test in the binary saw.
func noteConfigurations() []noteConfiguration {
	return []noteConfiguration{
		{
			Name: plainConfiguration,
			Why: "The configuration the rest of this package opens, and the one every other row is measured against. " +
				"It is the plainest one that works, so a note published here is one a caller gets without asking for anything.",
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb, on, nil, nil)
			},
		},
		{
			Name: "Flushing",
			Why: "Config.AllowFlush adds a note in both drivers saying that FlushDB empties a database this store shares. " +
				"It is the configuration the reader hid a fact about the server inside, precisely because nothing here had ever opened a store with it set.",
			Options: []string{"AllowFlush"},
			Moves:   driverNames(),
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.AllowFlush = true },
					func(c *goredis.Config) { c.AllowFlush = true })
			},
		},
		{
			Name: "Cached",
			Why: "Config.ClientSideCacheTTL exists in driver/redis alone, and the note it adds is the one asymmetry between the two client libraries that a descriptor can be made to show. " +
				"driver/goredis is opened plainly here because it has no such option, which is what makes this the row where an exemption is owed rather than a comparison.",
			Options: []string{"ClientSideCacheTTL"},
			Moves:   []string{rueidisDriver},
			Diverges: []divergence{
				{
					Field: "Consistency",
					Why: "A read answered from the cache in this process is a read of a value the server may already have changed, so driver/redis reports eventual consistency under this configuration and driver/goredis, which has no cache, goes on reporting what the server gives it. " +
						"The difference is the configuration's rather than the drivers': the same driver reports linearizable without the option, and a caller who requires linearizable reads is refused the cached store by Require rather than handed one quietly.",
				},
			},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				// The emulator has neither CLIENT subcommand, so without a
				// scripted answer the option cannot be configured at all and
				// this row would open a store with no cache and no note.
				on.scriptTracking(tb)
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.ClientSideCacheTTL = time.Minute },
					nil)
			},
		},
		{
			Name: "Unprobed",
			Why: "Config.ProbeServer off means nothing asks the server about itself, so the note each driver publishes about the eviction policy it read is published by neither. " +
				"A note that disappears is as much a difference as a note that appears, and a driver that went on publishing one here would be stating a fact it did not read.",
			Options: []string{"ProbeServer"},
			Moves:   driverNames(),
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				off := false
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.ProbeServer = &off },
					func(c *goredis.Config) { c.ProbeServer = &off })
			},
		},
		{
			Name: "Unchecked",
			Why: "Config.DisableHealthCheck takes the probe away by a different route from ProbeServer, because the probe rides on the health check, and a driver whose two routes disagreed would publish a fact it read in one configuration and not the other. " +
				"It is a separate row rather than the same one for that reason: they are two options and a caller sets one of them.",
			Options: []string{"DisableHealthCheck"},
			Moves:   driverNames(),
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.DisableHealthCheck = true },
					func(c *goredis.Config) { c.DisableHealthCheck = true })
			},
		},
		{
			Name:  "Evicting",
			Needs: needsAnEvictingServer,
			Why: "The server's own maxmemory-policy decides which of two notes each driver publishes, and every other row here runs against a server that discards nothing. " +
				"The note for a server that evicts says a value can disappear without anybody deleting it, which is a fact about the backend if anything is, and until this row existed it was published by both drivers and compared by nothing.",
			Moves: driverNames(),
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb, on, nil, nil)
			},
		},
		{
			Name:  "Cluster",
			Needs: needsACluster,
			Why: "The deployment shape is a configuration both drivers express and neither publishes a note for today, which is worth recording rather than assuming: this row is what fails when one of them starts publishing one. " +
				"The emulator answers CLUSTER SLOTS as a single node owning every slot, so both client libraries build genuine cluster clients against it and both drivers take their cluster paths, and the three-node deployment in the compose file is where the same row meets a cluster that really has several.",
			Options: []string{"Cluster"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.Cluster = true },
					func(c *goredis.Config) { c.Cluster = true })
			},
		},
		{
			Name: "Borrowed",
			Why: "The second constructor takes a client the caller built, so the policies that client carries are facts neither driver chose and only one of them reads. " +
				"It is the configuration the exemption list said it did not cover, and the two notes driver/goredis publishes about a lent client are exempt here rather than uncompared.",
			Moves: driverNames(),
			open:  borrowedDescriptors,
		},
		{
			Name:  "Scoped",
			Needs: needsSeveralDatabases,
			Why: "Config.DB and Config.ClientName change which database the store talks to and what the connection calls itself, and neither is a fact about the server that a caller is owed in prose. " +
				"The row exists to say that in a way a program checks, because the alternative is a reader assuming it of two fields nobody has opened a store with.",
			Options: []string{"DB", "ClientName"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.DB, c.ClientName = 3, "compared" },
					func(c *goredis.Config) { c.DB, c.ClientName = 3, "compared" })
			},
		},
		{
			Name: "KeyRules",
			Why: "Config.AllowEmptyKey and Config.BlockingDelete change which keys are accepted and which command a delete becomes, and a driver that published a note about either would be publishing a fact about itself rather than about the server. " +
				"Both are options a deployment really sets, so a note added under one of them would otherwise reach a caller uncompared.",
			Options: []string{"AllowEmptyKey", "BlockingDelete"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.AllowEmptyKey, c.BlockingDelete = true, true },
					func(c *goredis.Config) { c.AllowEmptyKey, c.BlockingDelete = true, true })
			},
		},
		{
			Name: "Batched",
			Why: "Config.ScanBatchSize and Config.MaxKeysPerRequest decide how many keys a request carries, which is a shape of conversation rather than a fact about the server. " +
				"They are here because a limit a driver publishes as prose would be exactly the kind of note that has to appear in both, and nothing would have seen it.",
			Options: []string{"ScanBatchSize", "MaxKeysPerRequest"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.ScanBatchSize, c.MaxKeysPerRequest = 32, 8 },
					func(c *goredis.Config) { c.ScanBatchSize, c.MaxKeysPerRequest = 32, 8 })
			},
		},
		{
			Name: "Logged",
			Why: "Config.Logger gives the store somewhere to write, and a store that said so in a descriptor would be describing this process rather than the backend. " +
				"The logger writes nowhere here because what is being decided is the descriptor rather than the logging, and a handler that wrote to the test's output would make every other row noisier.",
			Options: []string{"Logger"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				logger := slog.New(slog.DiscardHandler)
				return openBoth(tb,
					on,
					func(c *redis.Config) { c.Logger = logger },
					func(c *goredis.Config) { c.Logger = logger })
			},
		},
		{
			Name: "Pooled",
			Why: "Config.MinIdleConns exists in driver/goredis alone, because the two client libraries pool differently, and a connection pool is not something a descriptor has prose for. " +
				"driver/redis is opened plainly, so this row also says that a field one driver has and the other has not still leaves the notes equal.",
			Options: []string{"MinIdleConns"},
			open: func(tb testing.TB, on backend) (iqkvs.Descriptor, iqkvs.Descriptor) {
				return openBoth(tb,
					on,
					nil,
					func(c *goredis.Config) { c.MinIdleConns = 1 })
			},
		},
	}
}

// backend is the Redis a row of the matrix opens its two stores against.
//
// It exists so that one table of configurations is opened twice: against the
// in-process server every other check here uses, and against the pinned
// containers. A second table for the containers would be a second list of
// configurations, and two lists of configurations drift in exactly the way two
// drivers are not allowed to.
type backend struct {
	// name says which server a failure came from, which is the version rather
	// than the address: a reader who is told valkey8 disagreed knows what to
	// look at.
	name string
	// addrs is where both drivers dial. It is one address for a single server
	// and the seeds for a deployment addressed as a cluster.
	addrs []string
	// cluster says whether both drivers address this deployment as a cluster,
	// which is a property of the deployment rather than of a row: a single
	// server refuses the command a cluster client discovers slots with, and a
	// cluster refuses a command that names a database.
	cluster bool
	// offers names what this deployment has that a row may need of the server,
	// which is what [backend.provides] is asked.
	offers []string
	// empty removes whatever is in the keyspace between the two opens. It does
	// nothing against a server somebody else is using, because emptying a
	// shared database is not this package's to do, and it need not: opening a
	// store writes no key, it only asks the server about itself.
	empty func()
	// scriptTracking makes the server answer the two CLIENT subcommands the
	// client-side cache is built on. It is a scripted answer against the
	// emulator, which has neither, and nothing at all against a real server,
	// which has both.
	scriptTracking func(tb testing.TB)
}

// provides reports whether this deployment has what a row needs of the server.
//
// It is the deployment that is asked and not the row, and the difference is the
// finding this closes. The container table used to skip every row that needed
// anything at all, with a message saying the pinned stack had none of it, and by
// then the stack had a cluster: a row was reporting the absence of something
// that was running on the next port. A question the deployment answers cannot
// go stale that way, because a deployment that gains a cluster starts answering
// yes.
func (on backend) provides(need string) bool {
	return need == needsNothing || slices.Contains(on.offers, need)
}

// configs returns the plainest configuration of each driver against this
// deployment.
//
// The deployment shape is applied here rather than by a row, because a row
// moves a field and the shape is not a field a row may move: a row that set
// Cluster against a single server would be asking a server with cluster support
// disabled to discover its slots, and a deployment that is a cluster is one
// under every row rather than under the row named after it.
func (on backend) configs(name string) (redis.Config, goredis.Config) {
	first := rueidisConfigFor(on.addrs, name)
	first.Cluster = on.cluster
	second := goredisConfigFor(on.addrs, name)
	second.Cluster = on.cluster
	return first, second
}

// open builds whichever driver the name selects against this deployment.
func (on backend) open(tb testing.TB, driver, name string) iqkvs.Store {
	tb.Helper()

	first, second := on.configs(name)
	switch driver {
	case rueidisDriver:
		return openRueidisWith(tb, first)
	case goredisDriver:
		return openGoredisWith(tb, second)
	default:
		tb.Fatalf("no such driver: %s", driver)
		return nil
	}
}

// The things a row can need of the server rather than of the driver.
//
// They are named because a deployment that has not got one skips the row by
// name, which is a different outcome from the row passing: a run that reported
// success while executing nothing is the failure dev/integration exists to
// prevent.
const (
	needsNothing          = ""
	needsAnEvictingServer = "a server whose maxmemory-policy evicts"
	needsACluster         = "a server addressed as a cluster"
	// needsSeveralDatabases is what a row asking for a database other than the
	// first needs. A cluster has one database and both drivers refuse the
	// configuration outright, so the row is skipped there rather than failing
	// on a configuration the deployment cannot express.
	needsSeveralDatabases = "a server with more than one database"
)

// inProcessBackend is the emulator, started with whatever the row needs of it.
func inProcessBackend(tb testing.TB, cfg noteConfiguration) backend {
	tb.Helper()
	eviction := policyNoEviction
	if cfg.Needs == needsAnEvictingServer {
		eviction = policyEvicting
	}
	h := newHarnessEvicting(tb, eviction)
	return backend{
		name:  "the in-process server",
		addrs: []string{h.server.Addr()},
		// Every one of them. The emulator is started with whatever eviction
		// policy the row asks for, it answers CLUSTER SLOTS as a single node
		// owning every slot so that a cluster client builds against it, and it
		// has the sixteen databases a Redis has. What it cannot offer is a
		// deployment of several nodes, which is what the container table is
		// for.
		offers:         []string{needsAnEvictingServer, needsACluster, needsSeveralDatabases},
		empty:          h.server.FlushAll,
		scriptTracking: func(tb testing.TB) { h.recordAnswering(tb, answerTracking) },
	}
}

// plainRow returns the row every other row is measured against.
//
// It is looked up by name rather than by position, because a matrix reordered
// by somebody adding a row is a matrix whose baseline would otherwise move
// silently.
func plainRow(tb testing.TB) noteConfiguration {
	tb.Helper()
	for _, cfg := range noteConfigurations() {
		if cfg.Name == plainConfiguration {
			return cfg
		}
	}
	tb.Fatalf("the matrix has no row named %s, and every other row is measured against it", plainConfiguration)
	return noteConfiguration{}
}

// openBoth opens the two drivers against one server, each through the plain
// configuration with whatever the row moves applied to it.
//
// A nil mover means the row leaves that driver plain, which is how a row for an
// option only one of the two has is expressed: the other driver is opened as it
// always is, so the comparison is still between two stores talking to one
// server rather than between a store and nothing.
func openBoth(tb testing.TB, on backend, moveFirst func(*redis.Config), moveSecond func(*goredis.Config)) (first, second iqkvs.Descriptor) {
	tb.Helper()

	firstConfig, secondConfig := on.configs("compared")
	if moveFirst != nil {
		moveFirst(&firstConfig)
	}
	if moveSecond != nil {
		moveSecond(&secondConfig)
	}

	on.empty()
	first = iqkvs.Inspect(openRueidisWith(tb, firstConfig))
	on.empty()
	second = iqkvs.Inspect(openGoredisWith(tb, secondConfig))
	return first, second
}

// borrowedDescriptors opens both drivers over clients this package built and
// lent them.
//
// Both clients are built to retry, deliberately and symmetrically. The point of
// the row is what each driver says about a policy it did not choose, and a row
// that lent one driver a retrying client and the other a quiet one would be
// comparing two clients rather than two drivers.
func borrowedDescriptors(tb testing.TB, on backend) (first, second iqkvs.Descriptor) {
	tb.Helper()

	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{on.addrs[0]},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		tb.Fatalf("building the rueidis client this row lends: %v", err)
	}
	tb.Cleanup(client.Close)

	on.empty()
	lentFirst, err := redis.New(tb.Context(), client, redis.Config{Name: "compared"})
	if err != nil {
		tb.Fatalf("building a store over the borrowed rueidis client: %v", err)
	}
	tb.Cleanup(func() { _ = lentFirst.Close() })

	// MaxRetries is left at the library's own default, which is to retry, and
	// ContextTimeoutEnabled at its own default, which is to ignore the caller's
	// deadline. Both are what a caller who built a client without reading this
	// driver's documentation would lend it, which is the case the notes exist
	// for.
	lent := goredisclient.NewClient(&goredisclient.Options{Addr: on.addrs[0], PoolSize: 1})
	tb.Cleanup(func() { _ = lent.Close() })

	on.empty()
	lentSecond, err := goredis.New(tb.Context(), lent, goredis.Config{Name: "compared"})
	if err != nil {
		tb.Fatalf("building a store over the borrowed go-redis client: %v", err)
	}
	tb.Cleanup(func() { _ = lentSecond.Close() })

	return iqkvs.Inspect(lentFirst), iqkvs.Inspect(lentSecond)
}

// baselineOptions are the Config fields every row sets, which is what the plain
// configuration is made of.
//
// They are named rather than counted because [TestEveryConfigurationOptionIs
// Named] requires every field of either Config to appear exactly once across
// this, the rows' own options and the list of fields the comparison does not
// reach. A field that appeared in none of the three would be a configuration
// nobody had thought about, which is the shape of the finding this matrix was
// written for. It narrows that finding rather than closing it: what the three
// lists between them deliver is that every field is named, and the paragraph on
// [TestEveryConfigurationOptionIsNamed] says what naming a field is short of.
func baselineOptions() []string {
	return []string{
		"Addrs", "Name",
		"DialTimeout", "ReadTimeout", "WriteTimeout", "KeepAlive", "HealthTimeout",
		"PipelineConnections", "PoolSize",
	}
}

// unreachedOption is one Config field the comparison does not set, and why.
type unreachedOption struct {
	// Field is the name of the field, as the Config declares it.
	Field string
	// Why is what a reader needs in order to agree that leaving it out is a
	// boundary rather than an oversight, and what would decide it.
	Why string
}

// optionsOutsideTheComparison names every Config field no row sets.
//
// Each of them needs something this process does not have, and saying which is
// the point: a field on this list is owed to a deployment rather than forgotten,
// and the sentence beside it says what would reach it. The list is held to
// naming real fields by [TestEveryConfigurationOptionIsNamed], so a field
// renamed out of a Config takes its entry with it.
func optionsOutsideTheComparison() []unreachedOption {
	return []unreachedOption{
		{
			Field: "Username",
			Why: "A credential needs a server that demands one, and the emulator both rows run against has no access control, so a store opened with a username here is refused by one client library and ignored by the other. " +
				"What would reach it is the integration table against a Redis started with a user, and what it would decide is that neither driver puts the name in a note; dev/drivers/redis/integration_test.go is where that row belongs.",
		},
		{
			Field: "Password",
			Why: "The same, and with a rule of its own on top: a credential must never appear in a log, an error, a trace or a metric, and a note is prose a caller displays. " +
				"Each driver's own module decides that today, in its credentials tests, against a server that demands a password; a cross-driver row would need the same server and is owed to the integration table rather than to this one.",
		},
		{
			Field: "TLS",
			Why: "Transport security needs a server presenting a certificate, and the in-process server speaks plain TCP, so a store configured for TLS here never finishes dialling. " +
				"Each driver's own module opens one against a TLS listener; what is owed across the two is a row in the integration table, because the fact a caller reads out of it is whether both drivers describe a secured transport the same way.",
		},
		{
			Field: "SentinelMaster",
			Why: "A sentinel is a different deployment rather than another option, and the emulator answers none of its commands, so both drivers fail to open against it here. " +
				"The stack this repository pins has no sentinel either, so what would decide it is a sentinel in dev/integration/compose.yml, and the note to compare would be whatever each driver says about a master that can move.",
		},
		{
			Field: "ReadFromReplicas",
			Why: "Reading from a replica needs a replica, and the one-node emulator these rows run against is its own master: driver/goredis's client sends READONLY on a connection it means to read from and the emulator answers that it has no such command, so the store never opens. " +
				"What would reach it is a cluster with replicas, which the pinned stack has not got, and the row that would decide it belongs beside the cluster tables checkpoint 3.3(c) owes dev/integration.",
		},
		{
			Field: "CAS",
			Why: "The compare-and-swap strategies of criterion 34 are implemented in driver/redis alone, and the option produces a store type driver/goredis has no counterpart for at all, so there is no second descriptor to compare against. " +
				"It is not a gap in the comparison but a consequence of the mapping, and the notes that strategy publishes are decided inside driver/redis, where the other half of the pair does not exist.",
		},
		{
			Field: "Versioning",
			Why: "The other half of the same option, and outside for the same reason: it is the flag that makes driver/redis publish a version token, and driver/goredis publishes a note saying it maintains none. " +
				"That asymmetry is already in the exemption list as the pair of notes each driver publishes about criterion 34, so the field is described here and compared there.",
		},
	}
}

// openedValue is one Config field a row sets at one value out of more than two,
// and what the values nothing opens would still decide.
//
// The type is the answer to a reader's mutation and the answer is a narrowing
// rather than a fix. [TestEveryConfigurationOptionIsNamed] requires every field
// of either Config to be named by some row, and a reader read that as the field
// being exercised: they published a note in driver/goredis under
// Config.MaxKeysPerRequest == 1, which is a field the Batched row names and sets
// to eight, and the package printed ok. It is the same class as the third round
// one level down. A row reaches one configuration; a matrix of rows reaches the
// configurations somebody wrote; and a field with a range has values in it no
// row is ever going to open.
//
// So a bool is the only field this matrix really does exhaust: it has two
// values, the plain configuration leaves it at one and the row that names it
// sets the other. Every other field is opened at one value the row chose, and
// this list is where that is admitted with the rest of the range beside it. An
// entry is not a promise to come back; it is what the next reader reads before
// deciding that a field is covered.
type openedValue struct {
	// Field is the name of the field, as the Config declares it.
	Field string
	// Why says which value a row opens the field at and what a note published
	// under one of the others would be compared by, which today is nothing.
	Why string
}

// optionsOpenedAtOneValue names every Config field a row sets that has more
// than two values.
//
// It is held to exactly that set by [TestEveryConfigurationOptionIsNamed]: a
// bool named here is a field whose two values the matrix already opens, so the
// entry would be saying a range exists where none does, and a field with a
// range that no entry names is the reader's mutation with nobody having written
// it down.
func optionsOpenedAtOneValue() []openedValue {
	return []openedValue{
		{
			Field: "ClientSideCacheTTL",
			Why: "The Cached row opens it at one minute, which is long enough that nothing expires while the row runs, and the plain configuration leaves it at zero, which is the cache off. " +
				"Every duration in between is unopened, and the one that would decide something is a TTL short enough for an entry to lapse mid-run, because a driver that published a note about what a lapsed entry costs would publish it there and this comparison would never see it.",
		},
		{
			Field: "ProbeServer",
			Why: "The Unprobed row opens it at a pointer to false and the plain configuration leaves it nil, and those are two of the three states the field has. " +
				"The third is a pointer to true, which differs from nil for a borrowed client alone: unset probes a connection this driver built and does not probe one it was lent, so a caller who lends a client and asks for the probe anyway reaches a path no row here opens, and the row that would reach it is the Borrowed one with the pointer set.",
		},
		{
			Field: "DB",
			Why: "The Scoped row opens it at three and the plain configuration leaves it at zero, and the range is every index the server has databases for. " +
				"What the other indices would decide is nothing about the notes and one thing about the refusal: an index the server has not got fails the open rather than publishing a descriptor, so a note about a database that does not exist is a note neither driver can publish and a row for it would be a row that never returns two descriptors.",
		},
		{
			Field: "ClientName",
			Why: "The Scoped row opens it at the word this package names its stores by and the plain configuration leaves it empty, and the range is every string CLIENT SETNAME accepts. " +
				"The values outside that range are the interesting ones and they are refusals rather than notes: a name carrying a space or a newline is rejected by the server, so what is unopened here is an open that fails, and each driver's own module is where a refused name is decided.",
		},
		{
			Field: "ScanBatchSize",
			Why: "The Batched row opens it at thirty-two and the plain configuration leaves it at zero, which is the driver substituting its own default. " +
				"Unopened is every other count, and the one a reader would choose is one, because a scan that returns a key at a time is the shape where a driver might publish prose about how long an enumeration holds a connection; nothing here would compare it.",
		},
		{
			Field: "MaxKeysPerRequest",
			Why: "The Batched row opens it at eight and the plain configuration leaves it at zero, and this is the field a reader published a note under to show that named is not exercised: the note went into driver/goredis under a limit of one and the whole package printed ok. " +
				"A limit of one is a request per key, which is the shape a driver would describe in prose if it described any, and closing it needs either a row per value somebody can argue for or a driver that publishes the limit it is running at so that the descriptor carries the number rather than the prose.",
		},
		{
			Field: "Logger",
			Why: "The Logged row opens it at a handler that writes nowhere and the plain configuration leaves it nil, and what is unopened is every handler that writes something. " +
				"A descriptor is not where that would show, but a credential is: a logger at debug level is the configuration a password would reach a log through, and that is decided in each driver's own credentials tests against a server that demands one rather than here, where no row opens a store with a credential at all.",
		},
		{
			Field: "MinIdleConns",
			Why: "The Pooled row opens it at one and the plain configuration leaves it at zero, and unopened is every count above one, including the ones larger than Config.PoolSize. " +
				"That is the value worth a row if any is, because a minimum above the maximum is a configuration the client library reconciles silently and a driver could reasonably publish a note about; what would decide it is a row setting both fields together, which is also the combination this matrix has no row for.",
		},
	}
}

// TestEveryConfigurationMovesTheNotesItSaysItDoes holds the matrix to being a
// record of what each configuration really publishes.
//
// It is the rule the divergence list already applies to itself, moved to a
// list of configurations: an entry that exempts a field nothing differs on
// exempts nothing, and a row that claims to move a note and moves none is a row
// somebody could delete without any check noticing. The failure this catches in
// the other direction is the one that matters more: a note added to one driver
// under a configuration whose row says it adds none is named here, so the note
// cannot arrive without somebody writing down that it did.
func TestEveryConfigurationMovesTheNotesItSaysItDoes(t *testing.T) {
	plainFirst, plainSecond := bothDescriptors(t)
	plain := map[string][]string{rueidisDriver: plainFirst.Notes, goredisDriver: plainSecond.Notes}

	for _, cfg := range noteConfigurations() {
		t.Run(cfg.Name, func(t *testing.T) {
			if len(cfg.Why) < 120 {
				t.Errorf("the reason for %s is %d characters; a row of the matrix is a claim about what a configuration publishes and needs a reason somebody can disagree with", cfg.Name, len(cfg.Why))
			}

			first, second := cfg.open(t, inProcessBackend(t, cfg))
			checkMoves(t, cfg, plain, first, second)
		})
	}
}

// checkMoves compares what a row actually published with what the row says it
// publishes.
//
// It is a function of its own because the run against the pinned containers
// makes the same check, and for a reason the in-process run does not have: a
// row that reached the configuration nowhere would publish the plain notes,
// compare them successfully and report a pass, which is a run that passed by
// doing nothing. Holding each row to moving what it says it moves is what stops
// that, and it is the same statement either side.
func checkMoves(t *testing.T, cfg noteConfiguration, plain map[string][]string, first, second iqkvs.Descriptor) {
	t.Helper()
	published := map[string][]string{rueidisDriver: first.Notes, goredisDriver: second.Notes}

	for _, driver := range driverNames() {
		moved := !slices.Equal(published[driver], plain[driver])
		declared := slices.Contains(cfg.Moves, driver)
		switch {
		case moved && !declared:
			t.Errorf("%s publishes different notes under %s and the row says it publishes the same ones:\n%s\n"+
				"Either the row's Moves follows what the driver now does, having read the note that arrived, or the note does not belong under this configuration.",
				driver, cfg.Name, notesAdded(plain[driver], published[driver]))
		case !moved && declared:
			t.Errorf("the row says %s publishes different notes under %s and it publishes the same ones, so the row decides nothing it says it decides.\n"+
				"Either the note it was written for has gone, in which case so has the reason for the row, or the configuration no longer reaches it.",
				driver, cfg.Name)
		}
	}
}

// notesAdded renders what one note set has that another has not, in both
// directions, so that a failure says which sentence arrived rather than only
// that something did.
func notesAdded(before, after []string) string {
	var out strings.Builder
	for _, note := range after {
		if !slices.Contains(before, note) {
			out.WriteString("  + " + note + "\n")
		}
	}
	for _, note := range before {
		if !slices.Contains(after, note) {
			out.WriteString("  - " + note + "\n")
		}
	}
	return out.String()
}

// TestEveryConfigurationOptionIsNamed is what stops the matrix being a list
// somebody stopped adding to.
//
// A comparison over several configurations is still a comparison over the
// configurations somebody thought of, and the finding it closes was precisely
// that a note published under an unthought-of one is compared by nothing. So
// every exported field of either driver's Config must appear exactly once:
// among the fields the plain configuration sets, among the options a row moves,
// or among the fields written down as outside the reach of an in-process
// server. A field added to a Config after this was written belongs to none of
// the three and fails here, which is the only mechanical way to ask somebody
// whether it publishes a note.
//
// What that delivers is that every field is named, and named is less than
// exercised. A reader has been through the difference twice, in a scratch copy
// outside this repository, and both times the whole package printed ok:
//
//   - a note published in driver/goredis under Config.MaxKeysPerRequest == 1,
//     which is a field the Batched row names and sets to eight, so the field is
//     named and the value is not one any row opens;
//   - a note published in driver/goredis under Config.Cluster and
//     Config.AllowFlush together, which are two fields two different rows name
//     and no row sets at once.
//
// Neither class can be enumerated. A field with a range has more values than
// rows anybody will write, and thirteen options have more combinations than
// there are rows in any matrix, so this test narrows rather than closes. The
// narrowing that can be held mechanically is the first one:
// [optionsOpenedAtOneValue] requires every named field with more than two values
// to say which value a row opens it at and what the rest of the range would
// decide, and a bool is left out of that list because the plain configuration
// and the row between them give it both the values it has.
//
// The second is written down and not checked. What the next person would add is
// a row for the combinations somebody can argue for rather than for all of them:
// the two that a driver could plausibly branch on together are Cluster with
// AllowFlush, because the command that empties a database means something
// different when there are several nodes to empty, and MinIdleConns with
// PoolSize, because a minimum above the maximum is reconciled rather than
// refused. A cheaper close would be a driver publishing what it is running at
// instead of prose about it, since a descriptor field is compared under every
// row and a sentence is compared only where a row publishes it.
//
// Turning the enumeration round was considered and not done, and it is worth
// saying why, because it is the first thing the next reader will propose. The
// configurations are unbounded and the notes a driver can publish are not, so a
// list of every note in the two driver modules, held against the notes the rows
// actually publish, would name the ones no configuration here reaches. Three
// things are wrong with it. The notes are not enumerable from outside:
// driver/redis assembles one of its compare-and-swap notes out of the strategy's
// own words rather than writing it as a literal, so a scan of the source for
// string literals misses a note that exists today and misses by construction the
// next one written the same way. Most of what it found would be unreachable
// here rather than unreached: the compare-and-swap stores and the watching store
// publish the bulk of driver/redis's notes and this comparison opens neither,
// for reasons already written down beside Config.CAS and Config.Versioning, so
// the list would mostly restate those entries at greater length. And it compares
// nothing even where it works. A note is compared by opening two stores that
// publish it, so a list of notes no row reaches is a list of rows still owed: it
// makes the gap easier to see and leaves it exactly where it was.
//
// What none of this can enumerate is the axis that is not a field. The
// constructor that borrows a client is a row of the matrix and has no Config
// field at all, and so is the server's own eviction policy; both are named in
// the matrix and neither is reachable by walking a struct.
func TestEveryConfigurationOptionIsNamed(t *testing.T) {
	named := map[string]string{}
	claim := func(t *testing.T, field, by string) {
		if already, seen := named[field]; seen {
			t.Errorf("%s is named by both %s and %s; a field named twice is a field two readers each believe the other looked at", field, already, by)
			return
		}
		named[field] = by
	}

	for _, field := range baselineOptions() {
		claim(t, field, "the plain configuration")
	}
	for _, cfg := range noteConfigurations() {
		for _, field := range cfg.Options {
			claim(t, field, "the "+cfg.Name+" row")
		}
	}
	for _, outside := range optionsOutsideTheComparison() {
		claim(t, outside.Field, "the list of fields outside the comparison")
		t.Run(outside.Field, func(t *testing.T) {
			if len(outside.Why) < 120 {
				t.Errorf("the reason for %s is %d characters; a field the comparison does not reach needs a reason somebody can disagree with and a statement of what would reach it", outside.Field, len(outside.Why))
			}
		})
	}

	checkOpenedValues(t)

	declared := configurationFields()
	for _, field := range declared {
		if _, ok := named[field]; !ok {
			t.Errorf("%s is a field of one of the two Configs and no row sets it, the plain configuration does not set it, and nothing says why.\n"+
				"A configuration nobody has opened a store with is a configuration whose notes are compared by nothing, which is the failure this matrix exists to stop. Add it to a row, or to optionsOutsideTheComparison with the reason and what would reach it.",
				field)
		}
	}
	for field, by := range named {
		if !slices.Contains(declared, field) {
			t.Errorf("%s is named by %s and neither Config declares it, so the entry describes nothing", field, by)
		}
	}
}

// checkOpenedValues holds [optionsOpenedAtOneValue] to naming exactly the row
// options that have more than two values.
//
// The two directions fail for different reasons and both matter. A field with a
// range that no entry names is a field somebody is entitled to read as covered
// because a row names it, which is the reading a reader has already published a
// note underneath. A bool that an entry names is the opposite mistake: the
// plain configuration gives it one value and the row gives it the other, so an
// entry there would describe a range that does not exist and would make the list
// less worth reading.
//
// A field's kind is read from the struct rather than written down, for the
// reason the field names are: a bool that becomes an enumeration after this was
// written is precisely the field nobody would come back to.
func checkOpenedValues(t *testing.T) {
	t.Helper()

	kinds := configurationFieldKinds()
	setByRow, ranged := map[string]bool{}, map[string]bool{}
	for _, cfg := range noteConfigurations() {
		for _, field := range cfg.Options {
			setByRow[field] = true
			if kinds[field] != reflect.Bool {
				ranged[field] = true
			}
		}
	}

	named := map[string]bool{}
	for _, opened := range optionsOpenedAtOneValue() {
		t.Run(opened.Field, func(t *testing.T) {
			if named[opened.Field] {
				t.Errorf("%s is named twice, so neither entry is the one a reader is meant to believe", opened.Field)
			}
			named[opened.Field] = true

			switch {
			case !setByRow[opened.Field]:
				t.Errorf("%s is named here and no row sets it, so the entry says which value is opened of a field nothing opens.\n"+
					"Either a row that set it has gone, in which case so has the entry, or the field belongs in optionsOutsideTheComparison with what would reach it.", opened.Field)
			case !ranged[opened.Field]:
				t.Errorf("%s is a bool a row sets, so the plain configuration and the row between them open both the values it has and the entry describes a range that does not exist.\n"+
					"An entry that names nothing unopened is what makes the next reader distrust the ones that do.", opened.Field)
			}

			if len(opened.Why) < 120 {
				t.Errorf("the reason for %s is %d characters; a field opened at one value out of many needs a reason saying which value that is and what the rest of the range would decide", opened.Field, len(opened.Why))
			}
		})
	}

	for field := range ranged {
		if !named[field] {
			t.Errorf("a row sets %s and it has more than two values, and nothing says which one the row opens it at.\n"+
				"That is the reading this test is narrowed against: a field a row names is a field opened at one value, and a note published under any of the others is compared by nothing here. Add it to optionsOpenedAtOneValue with the value the row opens and what the rest of the range would decide.",
				field)
		}
	}
}

// configurationFieldKinds returns the kind of every exported field of either
// driver's Config, by name.
//
// The two Configs share the names they share with the same type, so one map
// serves both; a name that appeared in both with two kinds would be a real
// divergence between the drivers and is reported rather than resolved.
func configurationFieldKinds() map[string]reflect.Kind {
	out := map[string]reflect.Kind{}
	for _, t := range []reflect.Type{reflect.TypeFor[redis.Config](), reflect.TypeFor[goredis.Config]()} {
		for field := range t.Fields() {
			if !field.IsExported() {
				continue
			}
			if seen, ok := out[field.Name]; ok && seen != field.Type.Kind() {
				// Two Configs declaring one name with two kinds is a
				// divergence the comparison would have to know about, so it is
				// left as the zero kind rather than as one of the two, which
				// puts the field in the list that has to name it.
				out[field.Name] = reflect.Invalid
				continue
			}
			out[field.Name] = field.Type.Kind()
		}
	}
	return out
}

// configurationFields returns the name of every exported field of either
// driver's Config.
//
// It is read from the types rather than written out, for the reason the
// descriptor comparison reads its own fields from the descriptor: a field added
// after this was written is exactly the field nobody would think to name.
func configurationFields() []string {
	var out []string
	for _, t := range []reflect.Type{reflect.TypeFor[redis.Config](), reflect.TypeFor[goredis.Config]()} {
		for field := range t.Fields() {
			if field.IsExported() && !slices.Contains(out, field.Name) {
				out = append(out, field.Name)
			}
		}
	}
	slices.Sort(out)
	return out
}
