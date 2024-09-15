package kvtest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs"
)

// Checks returns every mechanised the driver report check, in item order.
//
// Each one declares the item it serves, the capability a store must advertise
// for it to mean anything, and whether it needs a backend. The gating is
// declared here rather than worked out by whoever runs the suite, for the same
// reason the conformance suite gates on capability bits: the person writing the
// check is the only one who knows what it needs, and a runner that guessed
// would either skip checks that would have run or hang on checks that cannot.
func Checks() []Check {
	return []Check{
		{
			Item: 1, Name: "Item01/UsableStoreOrAnError",
			Clause:  "that the constructor returns a usable store or an error and never both nothing",
			applies: needsConstruction,
			run:     item1Usable,
		},
		{
			Item: 1, Name: "Item01/ValidationBeforeAvoidableIO",
			Clause:  "that an invalid configuration is refused with a structured error carrying no secret",
			applies: needsInvalidConfigurations,
			run:     item1Validation,
		},
		{
			Item: 1, Name: "Item01/RenderingRedactsSecrets",
			Clause:  "that Config.String renders the effective configuration with its secrets redacted",
			applies: needsRendering,
			run:     item1Rendering,
		},
		{
			Item: 1, Name: "Item01/NothingTheDriverNamesPrintsASecret",
			Clause:  "that none of the values this driver names prints a credential under any of package fmt's verbs, each plain and with the plus and hash flags, through either standard log/slog handler, or as JSON, where printing a credential means writing it in one of the forms those same verbs and those same encoders give it and not in any shape a value's own method invented, which the undecided clause below says plainly; the values are the ones the driver lists and not every value it builds, which another clause below says plainly, and %p is driven only against the values package fmt answers it from an address for and %w against none, for the reason the clause after that gives",
			applies: needsPrintedValues,
			run:     item1Printing,
		},
		{
			Item: 1, Name: "Item01/AValueNothingCanStopPrintingStillPrintsIt",
			Clause:  "that every value this driver declares it cannot stop printing a credential still prints one, so that the day the library behind it stops, this check fails and the declaration goes",
			applies: needsDeclaredLeaks,
			run:     item1DeclaredLeaks,
		},
		{
			Item: 1, Name: "Item01/TheLifecycleLogCarriesNoCredential",
			Clause:  "that opening and closing the store with a logger writes no credential in any form into any record, and that opening it with no logger writes no record at all, which is the defaults clause of section 1 as a test rather than as a sentence",
			applies: needsLifecycleLog,
			run:     item1LifecycleLog,
		},
		{
			Item: 1, Name: "Item01/HealthCheckIsBounded",
			Clause:     "that the one health check the constructor performs is bounded",
			applies:    needsUnreachable,
			Connection: NeedsBackend,
			run:        item1Bounded,
		},
		{
			Item: 2, Name: "Item02/Cancellation",
			Clause: "that every potentially blocking operation honours a cancelled context",
			run:    item2Cancellation,
		},
		{
			Item: 2, Name: "Item02/Deadline",
			Clause: "that every potentially blocking operation honours an expired deadline",
			run:    item2Deadline,
		},
		{
			Item: 2, Name: "Item02/CancelledBeforeStartSendsNothing",
			Clause: "that a call cancelled before it starts changes nothing",
			run:    item2SendsNothing,
		},
		{
			Item: 3, Name: "Item03/CloseTwice",
			Clause: "that Close is idempotent",
			run:    item3CloseTwice,
		},
		{
			Item: 3, Name: "Item03/CloseConcurrently",
			Clause: "that Close is safe from several goroutines at once",
			run:    item3CloseConcurrently,
		},
		{
			Item: 3, Name: "Item03/CloseWithOperationsInFlight",
			Clause: "that Close with operations in flight leaves behind no goroutine, no file descriptor where the platform counts them and no connection where the driver counts them",
			run:    item3CloseInFlight,
		},
		{
			Item: 3, Name: "Item03/BorrowedClientSurvivesClose",
			Clause:  "that Close releases only what the constructor owned",
			applies: needsBorrowed,
			run:     item3Borrowed,
		},
		{
			Item: 4, Name: "Item04/NestedConformance",
			Clause: "that conformance passes under Prefix, Typed, emulate and Faulty",
			run:    item4Nestings,
		},
		{
			Item: 5, Name: "Item05/ErrorsCarryNoKeyOrValue",
			Clause: "the rule of section 5 that keys and values never appear in Error",
			run:    item5ErrorText,
		},
		{
			Item: 5, Name: "Item05/MissIsNeverAnOpError",
			Clause: "the rule of section 5 that a miss is never an *OpError",
			run:    item5MissIsNotAnError,
		},
		{
			Item: 5, Name: "Item05/CounterEncodingIsWhatTheDescriptorSays",
			Clause: "the counter-encoding half of item 5, that a counter is stored as the descriptor says it is",
			Needs:  iqkvs.CapCounter,
			run:    item5CounterEncoding,
		},
		{
			Item: 6, Name: "Item06/DescriptorIsComplete",
			Clause: "that every descriptor field the driver report names is stated or reported unknown, and that the scan descriptor and the limits agree with the capabilities",
			run:    func(t *testing.T, s Subject) { item6Complete(t, s) },
		},
		{
			Item: 6, Name: "Item06/DescriptorIsConstantAndPerformsNoIO",
			Clause: "the rule of section 4 that Descriptor performs no input or output and never changes",
			run:    item6Constant,
		},
		{
			Item: 7, Name: "Item07/PublishedLimitsAreEnforced",
			Clause:  "that a key or value beyond the published limit is refused by name",
			applies: needsPublishedLimits,
			run:     item7Limits,
		},
		{
			Item: 11, Name: "Item11/OverheadAgainstTheRawClientIsPublished",
			Clause:  "that a raw-client-versus-adapter benchmark for this driver exists, that the artefact it ran into is in this tree, and that the benchmarks document publishes its rows with the difference beside them, which is the branch of the item this repository takes: the delta documented rather than shown to be within the section 3 budget. A row is matched to the driver by the module it names, so for a driver shipping several variants this decides that the module's benchmark is published and not that every variant it ships is priced, and for a Tier 1 driver it decides as well that the artefact is the release the compatibility manifest is releasing, because that is what a benchmark owed on every release means",
			applies: needsRawClientBenchmark,
			run:     item11Overhead,
		},
		{
			Item: 12, Name: "Item12/FuzzTargets",
			Clause:  "that the driver's package declares fuzz targets, and that every target it claims elsewhere is really there",
			applies: needsPackage,
			run:     item12Fuzz,
		},
		{
			Item: 12, Name: "Item12/ConnectionStringIsFuzzed",
			Clause:  "that a target reaches the configuration or connection-string parsing of a driver that publishes a grammar",
			applies: needsConnectionStringGrammar,
			run:     item12ConnectionString,
		},
		{
			Item: 13, Name: "Item13/ModuleIsDeclared",
			Clause:  "that a driver in a module of its own is in the workspace, the compatibility manifest and an allowlist",
			applies: needsOwnModule,
			run:     item13Module,
		},
		{
			Item: 14, Name: "Item14/Documentation",
			Clause:  "that the package documentation states the four things item 14 names",
			applies: needsDoc,
			run:     item14Documentation,
		},
		{
			Item: 15, Name: "Item15/MappingDocumentAgreesWithTheStore",
			Clause:  "that the conformance mapping document describes the store that is running",
			applies: needsMapping,
			run:     item15Mapping,
		},
	}
}

// needsConstruction and the predicates beside it say why a check cannot run
// against a subject, or nothing when it can. They exist so that a driver that
// has not yet supplied a hook sees the item reported as not decided rather than
// as passed.
func needsConstruction(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || s.Construction.Valid == nil {
		return "the driver supplied no constructor for the report to drive"
	}
	return ""
}

func needsInvalidConfigurations(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || len(s.Construction.Invalid) == 0 {
		return "the driver named no configuration that must be refused"
	}
	return ""
}

// needsPrintedValues gates the printing check on the driver having a credential
// at all.
//
// A driver reaching a backend over a local file or a socket with no
// authentication has none, and a check looking for a credential that does not
// exist would pass for every driver whatever it printed. What it does not gate
// on is the driver having supplied the values: a driver that names a credential
// and no value to print fails inside the check, because the list of values is
// the one thing only the driver knows and leaving it out must not read as a
// pass.
// needsLifecycleLog gates the lifecycle-log check on the driver having supplied
// the hook and having a credential for the check to look for.
//
// A driver with no credential has nothing for a log line to leak, and the check
// would pass for every driver whatever it wrote.
func needsLifecycleLog(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || s.Construction.Logged == nil {
		return "the driver supplied no way to open it with a logger"
	}
	if len(s.Construction.Secrets) == 0 {
		return "the driver named no credential, so there is nothing for a log line to leak"
	}
	return ""
}

func needsPrintedValues(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || len(s.Construction.Secrets) == 0 {
		return "the driver named no credential, so there is nothing for a printer to leak"
	}
	return ""
}

// needsDeclaredLeaks gates the check that holds a declared leak to still being
// one.
//
// A driver with nothing to declare is the ordinary case and skips, because a
// check over an empty list decides nothing. A driver that named a credential
// and nothing it cannot protect is not failed here: not having such a value is
// the state every driver should be in.
func needsDeclaredLeaks(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || len(s.Construction.PrintsASecret) == 0 {
		return "the driver declared no value it cannot stop printing a credential, which is the state to be in"
	}
	if len(s.Construction.Secrets) == 0 {
		return "the driver named no credential, so a value cannot be declared to print one"
	}
	return ""
}

func needsRendering(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || s.Construction.Render == nil {
		return "the driver supplied no rendering of its configuration"
	}
	return ""
}

func needsUnreachable(s Subject, d iqkvs.Descriptor) string {
	if s.Construction == nil || s.Construction.Unreachable == nil || s.Construction.Bound <= 0 {
		return "the driver named no unreachable address and bound to measure the health check against"
	}
	return ""
}

func needsBorrowed(s Subject, d iqkvs.Descriptor) string {
	if s.Borrowed == nil {
		return "the driver has no client for a caller to lend it"
	}
	return ""
}

func needsPublishedLimits(s Subject, d iqkvs.Descriptor) string {
	if d.Limits.MaxKeyBytes <= 0 && d.Limits.MaxValueBytes <= 0 {
		return "the store publishes no key or value limit, so there is no published limit to enforce"
	}
	return ""
}

func needsPackage(s Subject, d iqkvs.Descriptor) string {
	if s.Package == "" {
		return "the subject named no package directory, and these checks read the driver's source rather than its behaviour"
	}
	return ""
}

// needsConnectionStringGrammar reports why the connection-string half of item
// 12 cannot decide anything about this driver.
//
// The obligation follows from publishing a grammar. A driver that publishes
// none is owed no target over one, and running the check against it would
// print a pass for a clause nothing exercised, which is exactly the shape this
// report exists to refuse.
func needsConnectionStringGrammar(s Subject, d iqkvs.Descriptor) string {
	if why := needsPackage(s, d); why != "" {
		return why
	}
	grammar, err := DeclaresConnectionString(s.packageDir())
	if err != nil {
		return "the driver's package could not be read: " + err.Error()
	}
	if !grammar {
		return "the package publishes no connection string grammar, so item 12 asks it for no target over one"
	}
	return ""
}

// needsRawClientBenchmark reports why item 11's check cannot decide anything
// about this driver.
//
// It is [overheadUndecidable] under the name the check list uses, and it takes
// the descriptor only because every predicate here does. What decides the item
// is a question about the tree rather than about the store, so the descriptor
// has nothing to say about it.
func needsRawClientBenchmark(s Subject, d iqkvs.Descriptor) string {
	return overheadUndecidable(s)
}

// overheadUndecidable reports why nothing here can decide item 11 for this
// driver, or nothing when it can.
//
// Two subjects reach this. A driver inside the root module has no third-party
// client, because the root module has no third-party dependency at all, so
// there is no raw arm for an adapter to be priced against and a check looking
// for one would report every driver in the root module as missing a benchmark
// it is not owed. A driver outside this repository has its own documents and
// its own artefacts, and this check reads neither, so it says so rather than
// failing a driver for not keeping its figures where this repository keeps its
// own.
func overheadUndecidable(s Subject) string {
	if s.Package == "" {
		return "the subject named no package directory, and this check reads what the repository publishes about that module"
	}
	own, err := InOwnModule(s.Package)
	if err != nil {
		return "the driver's module could not be read: " + err.Error()
	}
	if !own {
		return "this driver ships inside the root module, which has no third-party dependency, so it is built on no client library " +
			"and there is no raw arm for an adapter to be priced against"
	}
	if why := overheadDocumentMissing(s.Package); why != "" {
		return why
	}
	return ""
}

// overheadDocumentMissing reports why the documents this check reads are not
// here, or nothing when they are.
func overheadDocumentMissing(dir string) string {
	layout, err := moduleLayout(dir)
	if err != nil {
		return "the driver's module could not be read: " + err.Error()
	}
	if _, err := os.Stat(filepath.Join(layout.rootDir, benchmarksDocument)); err != nil {
		return "the workspace above this driver has no " + benchmarksDocument +
			", so this check has no published figures to read; a driver outside this repository publishes its own and is judged on those"
	}
	return ""
}

// needsOwnModule reports why item 13's module check cannot decide anything
// about this driver.
//
// Everything the item asks for is about a module of the driver's own: an entry
// in the workspace, an entry in the compatibility manifest and an allowlist
// beside it. A driver inside the root module owes none of the three, so the
// check would return no complaints whatever the tree looked like.
func needsOwnModule(s Subject, d iqkvs.Descriptor) string {
	if why := needsPackage(s, d); why != "" {
		return why
	}
	own, err := InOwnModule(s.packageDir())
	if err != nil {
		return "the driver's module could not be read: " + err.Error()
	}
	if !own {
		return "this driver ships inside the root module, which is in the workspace by definition and has no allowlist because it has no dependencies, so there is nothing here to check"
	}
	return ""
}

func needsDoc(s Subject, d iqkvs.Descriptor) string {
	if s.Doc == "" {
		return "the driver named no file carrying its package documentation"
	}
	return ""
}

func needsMapping(s Subject, d iqkvs.Descriptor) string {
	if s.Mapping == "" {
		return "the driver named no conformance mapping document"
	}
	return ""
}
