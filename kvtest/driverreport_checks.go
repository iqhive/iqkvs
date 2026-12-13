package kvtest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/namespace"
)

// Construction is how a driver's constructor is reached, which item 1 is about.
//
// A constructor cannot be checked through the [Store] interface, because by the
// time there is a store the constructor has already returned. So a driver hands
// over the few closures the item needs and the check drives them, rather than
// every driver writing the same four cases by hand and each getting one of them
// slightly wrong.
type Construction struct {
	// Valid builds a store from a configuration that is expected to work.
	Valid func(tb testing.TB) (iqkvs.Store, error)

	// Invalid lists configurations that must be refused before any avoidable
	// input or output happens.
	Invalid []InvalidConfig

	// Render is Config.String() for a configuration carrying every value named
	// in Secrets, so that the redaction can be checked on the rendering a
	// caller would actually log.
	Render func() string

	// Secrets are the values that must appear in no rendering and in no error.
	// They are the credentials the configuration was given, not a pattern.
	Secrets []string

	// Printed is every value this driver builds from a configuration carrying
	// those secrets that a program could hand to a printer: the configuration
	// itself, the store built from it, and anything else of the driver's that
	// keeps one.
	//
	// It exists because Render alone decides too little. Config.String is a
	// method, and a method is exactly what package fmt refuses to call on a
	// value it reached through an unexported field, so a store keeping its
	// configuration by value prints every character of it whatever String
	// says. The check drives the four verbs and log/slog over each of these
	// rather than over the rendering, because those are what a program writes.
	//
	// Every driver supplies it. A driver that leaves it out fails the check
	// rather than skipping it, because the one thing worse than a credential
	// in a log is a report saying nothing put one there.
	Printed func(tb testing.TB) []Printable

	// PrintsASecret is every value this driver hands a caller that prints a
	// credential and that nothing in this repository can stop.
	//
	// It exists because one of them is real. A driver's escape hatch returns
	// the client library's own type, and a client library may keep its
	// credentials in exported fields: go.etcd.io/etcd/client/v3 keeps the user
	// name and the password it authenticated with in Client.Username and
	// Client.Password, and a printer walking that struct writes both. No method
	// in this repository can change that, because the type belongs to somebody
	// else, and the three ways out are all worse than saying so: returning
	// something that is not the native client defeats the hatch, clearing the
	// fields breaks the library's own re-authentication, and saying nothing is
	// how the leak stayed unnoticed.
	//
	// So a driver names such a value here and the check drives it the opposite
	// way round: it requires the leak to still be there. A run that finds the
	// credential gone fails, which is how the day the library stops keeping it
	// in the open becomes a day somebody notices, and the fix is then to delete
	// the declaration and move the value into Printed. The report prints every
	// entry beside item 1 as a clause nothing decided, with the reason the
	// entry gives, so a reader of the report meets the leak rather than
	// inferring it from a list they cannot see.
	//
	// It is not an escape from the check. A value goes here only when the
	// credential is in a type this repository does not own; a value of the
	// driver's own that leaks is a defect in the driver.
	PrintsASecret []KnownLeak

	// Unreachable builds a store against an address that cannot answer, so
	// that the bound on the health check can be measured rather than trusted.
	// It needs a network, so the check that uses it declares a backend.
	Unreachable func(tb testing.TB) (iqkvs.Store, error)

	// Bound is how long the constructor's one health check is allowed to take.
	// Zero means the check that measures it does not run.
	Bound time.Duration

	// Logged builds a store from a configuration carrying every value in
	// Secrets, with logger as its lifecycle logger, and closes it before
	// returning where it can.
	//
	// A nil logger means the store is built with none, which is the half of the
	// check that decides the telemetry contract's defaults clause: a driver that fell back
	// to slog.Default when it was given no logger would emit records a program
	// never asked for, and the only way to see that is to install a handler as
	// the default and find nothing in it.
	//
	// It exists because nothing else in this file sees the attribute list a
	// driver passes to Logger.Info. Render, Printed and PrintsASecret between
	// them cover what a program hands a printer, and a lifecycle log is what
	// the driver hands one on the program's behalf. Today those attributes are
	// counts, booleans and probe outcomes, so nothing leaks, and nothing
	// mechanically keeps it that way: the day somebody adds an address or a
	// user name to that line is the day it stops being true.
	Logged func(tb testing.TB, logger *slog.Logger) error
}

// Printable is one value a driver builds that somebody may print.
type Printable struct {
	// Name says what the value is, and names the subtest. It is what a failure
	// reports, because the failure must not quote the text it is about.
	Name string

	// Value is the value itself, handed to the printer as it stands. A store
	// is passed as the pointer a caller holds, not dereferenced, because the
	// pointer is what a caller has and what they would print.
	Value any
}

// KnownLeak is one value a driver hands a caller that prints a credential and
// that this repository cannot stop.
//
// Name and Why are here rather than worked out from the value because they are
// what the report prints. A reader of a driver's acceptance has no way to run
// the check and no way to see the list, so the two sentences that tell them
// which value it is and what keeps the credential in the open have to travel
// with the declaration.
type KnownLeak struct {
	// Name says which value it is, and names the subtest. It is what a failure
	// reports, because the failure must not quote the credential it is about.
	Name string

	// Why says what keeps the credential where a printer reaches it, in one
	// sentence and naming the type that owns the field. It is printed in the
	// report beside item 1, which is where a reader meets it.
	Why string

	// Build returns the value, built from a configuration carrying every
	// credential named in Secrets. It is a closure for the reason Printed is:
	// building it may need a backend and a test to fail against.
	Build func(tb testing.TB) any
}

// InvalidConfig is one configuration the constructor must refuse.
type InvalidConfig struct {
	// Name says what is wrong with it, and names the subtest.
	Name string

	// Open attempts the construction. It must return no store and an error.
	Open func(tb testing.TB) (iqkvs.Store, error)

	// Sentinel is the error the refusal must wrap. Nil means
	// [iqkvs.ErrInvalidArgument], which is what a validation failure is.
	Sentinel error
}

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
// Three subjects reach this. A driver inside the root module has no third-party
// client, because the root module has no third-party dependency at all, so
// there is no raw arm for an adapter to be priced against and a check looking
// for one would report every driver in the root module as missing a benchmark
// it is not owed. A driver outside this repository has its own documents and
// its own artefacts, and this check reads neither, so it says so rather than
// failing a driver for not keeping its figures where this repository keeps its
// own. A driver here whose benchmark is defined, in a tree no results have been
// published in, has nothing to be read either; see [overheadUnpublished].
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
	return overheadUnpublished(s.Package)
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

// item1Usable checks the pair the constructor returns.
func item1Usable(t *testing.T, s Subject) {
	store, err := s.Construction.Valid(t)
	switch {
	case err != nil && store != nil:
		t.Fatalf("the constructor returned both a store and an error (%v), so a caller cannot tell what happened",
			withoutSecrets(err.Error(), s.Construction.Secrets))
	case err != nil:
		t.Fatalf("the documented configuration was refused: %v",
			withoutSecrets(err.Error(), s.Construction.Secrets))
	case store == nil:
		t.Fatal("the constructor returned no store and no error, which is the one pair a caller cannot check for")
	}
	defer closeStore(t, store)

	// A store that cannot serve a read is not a usable store, whatever the
	// constructor returned.
	if _, _, err := store.Get(t.Context(), "driver-report-item-1"); err != nil {
		t.Errorf("the store the constructor returned cannot serve a read: %v", err)
	}
}

// item1Validation checks that an invalid configuration is refused, that the
// refusal is inspectable, and that it carries no credential.
func item1Validation(t *testing.T, s Subject) {
	for _, bad := range s.Construction.Invalid {
		t.Run(bad.Name, func(t *testing.T) {
			store, err := bad.Open(t)
			if store != nil {
				closeStore(t, store)
				t.Error("an invalid configuration produced a store, which the caller will use")
			}
			if err == nil {
				t.Fatal("an invalid configuration was accepted")
			}

			sentinel := bad.Sentinel
			if sentinel == nil {
				sentinel = iqkvs.ErrInvalidArgument
			}
			if !errors.Is(err, sentinel) {
				t.Errorf("the refusal does not wrap %v, so a caller cannot tell a misconfiguration from an outage: %v",
					sentinel, withoutSecrets(err.Error(), s.Construction.Secrets))
			}
			// the error-classification contract: a validation error is never retryable. A caller that
			// retried one would loop for ever on a typo.
			if iqkvs.IsRetryable(err) {
				t.Error("the refusal of an invalid configuration is marked retryable")
			}
			assertNoSecret(t, "the constructor's error", err.Error(), s.Construction.Secrets)
		})
	}
}

// item1Rendering checks the rendering a caller would log at startup.
func item1Rendering(t *testing.T, s Subject) {
	rendered := s.Construction.Render()
	if strings.TrimSpace(rendered) == "" {
		t.Fatal("the configuration renders as nothing, so it cannot serve the startup log it exists for")
	}
	assertNoSecret(t, "the rendered configuration", rendered, s.Construction.Secrets)
}

// printingVerbs are the formatting verbs the check drives.
//
// Every verb package fmt defines for an operand is here except %p, each on its
// own, with the plus flag and with the hash flag. The list it replaced held
// five, and the five were the ones package fmt consults a method for: a
// Stringer answers %v, %s, %q, %x and %X, and a GoStringer answers %#v. Every
// other verb is answered by reporting the value the verb did not suit, and that
// report restarts the walk with every method turned off, so it reaches the
// fields a method would have hidden. A store that had learnt to describe itself
// therefore passed all five and still printed its password under %c, %d, %t,
// %U and the rest, which is a check agreeing with the thing it was meant to
// refute.
//
// What answers all of them is a Format method, because package fmt consults a
// Formatter before either of the other two and for every verb. So the widened
// list is also what decides whether a driver has written one.
//
// %p is driven by [addressVerbs] rather than here, because package fmt answers
// it from the operand's address before it consults any method, and only some
// operands have one.
//
// %w is not driven at all and cannot be. Package fmt rejects it for an operand
// that is not an error before it looks for a Formatter, and the rejection is
// itself the report that restarts the walk, so it reaches the fields of every
// operand whatever methods that operand has. It is the residual [Hidden]
// describes with a different cause, and item 1 carries it as an undecided
// clause. What stands between a program and it is go vet, which refuses that
// verb in a literal format string outside Errorf.
//
// It is a function rather than a table because this repository keeps no
// package-level state.
func printingVerbs() []string {
	verbs := []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't', 'T'}
	out := make([]string, 0, 3*len(verbs))
	for _, verb := range verbs {
		out = append(out,
			"%"+string(verb),
			"%+"+string(verb),
			"%#"+string(verb))
	}
	return out
}

// addressVerbs are the verbs package fmt answers from the operand's address.
//
// They are driven against the values that have one, which is what [hasAddress]
// decides. A value that has none is where this check stops and says so: package
// fmt reports %p of such a value as a verb that did not suit it and then walks
// it with every method turned off, exactly as it does for a value reached
// through somebody else's unexported field, and a method cannot be reached on
// either path. [Hidden] documents that residual and item 1 carries it as an
// undecided clause beside %w, which has the same cause.
func addressVerbs() []string { return []string{"%p", "%+p", "%#p"} }

// hasAddress reports whether package fmt will answer %p from the value rather
// than report it as a verb that did not suit.
func hasAddress(value any) bool {
	v := reflect.ValueOf(value)
	if !v.IsValid() {
		return false
	}
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer,
		reflect.Slice, reflect.UnsafePointer:
		return true
	default:
		return false
	}
}

// Hidden returns a value wrapped so that a printer cannot ask it anything.
//
// It is how a driver says that one of its values must be safe to print from
// inside somebody else's type as well as on its own. Package fmt will not call
// String, GoString, Format or LogValue on a value it reached through an
// unexported field, because such a value cannot be turned back into an
// interface, so a type that answers for itself when printed directly can still
// be walked field by field when it is printed as part of something larger.
// Wrapping it here is what tells the check to look at that case.
//
// A driver wraps the values it builds, which is its store. It must not wrap a
// configuration whose credential is an ordinary string field: nothing can save
// that one, because the walk reaches the field itself and prints it, and a
// check asking for the impossible is a check somebody deletes.
func Hidden(value any) any { return hidden{value: value} }

// hidden is the wrapper [Hidden] returns. The field is unexported because that
// is the whole of what it is for.
type hidden struct{ value any }

// item1Printing drives every value the driver builds through the printers a
// program has.
//
// The rendering check beside it decides what Config.String returns, which is
// what a driver controls. This decides what happens when nobody calls it: a
// printer walking a struct by reflection reaches the fields a method would have
// hidden, and a credential a driver kept by value is printed in full. Section
// 1 says a credential appears in no log, and a log line is written by whatever
// verb the person writing it reached for.
func item1Printing(t *testing.T, s Subject) {
	if s.Construction.Printed == nil {
		t.Fatal("the driver named no value for this check to print, so nothing decides whether printing one of its values writes a credential")
	}
	values := s.Construction.Printed(t)
	if len(values) == 0 {
		t.Fatal("the driver named an empty list of values to print, so nothing decides whether printing one of its values writes a credential")
	}
	if len(s.Construction.Secrets) == 0 {
		t.Fatal("the driver named no credential, so printing its values decides nothing")
	}

	// A credential held as bytes is printed as a list of numbers rather than as
	// its text, so a search for the text alone would report a leak of key
	// material as clean. Every form a printer can produce is searched for
	// instead.
	forms := printedForms(s.Construction.Secrets)

	for _, printable := range values {
		t.Run(printable.Name, func(t *testing.T) {
			for _, r := range renderingsOf(printable.Name, printable.Value) {
				assertNoPrintedSecret(t, r.what, r.text, forms)
			}
		})
	}
}

// item1LifecycleLog holds the records a driver writes to the same rule its
// renderings are held to.
//
// the instrumentation attachment says a driver accepts a logger for open, health check, probe outcome
// and close, and this is the only check that reads what those records contain.
// The machinery beside it is thorough about the neighbouring question:
// Construction carries Render, Secrets, Printed and PrintsASecret,
// printedForms knows the shapes a secret takes when a printer reaches it, and
// CheckPrintedSecrets scans source for the shape that prints a text containing
// one. Between them they cover what a program hands a printer. None of them
// sees the attribute list a driver passes to Logger.Info.
//
// The second half is the defaults clause of the telemetry contract, which said that core
// and drivers emit no logs by default and which nothing had ever driven. A
// handler is installed as the process default and the store is opened with no
// logger; a driver that reached for slog.Default rather than for the logger it
// was given writes into it, and this is where that is found.
func item1LifecycleLog(t *testing.T, s Subject) {
	forms := printedForms(s.Construction.Secrets)

	t.Run("WithALogger", func(t *testing.T) {
		capture := &capturingHandler{}
		if err := s.Construction.Logged(t, slog.New(capture)); err != nil {
			t.Fatalf("opening with a logger: %v", err)
		}
		records := capture.text()
		if records == "" {
			t.Fatal("opening and closing the store with a logger wrote no record at all, " +
				"so this check decided nothing; the instrumentation attachment says a driver logs open, health check, " +
				"probe outcome and close")
		}
		assertNoPrintedSecret(t, "a lifecycle record", records, forms)
	})

	t.Run("WithNoLogger", func(t *testing.T) {
		capture := &capturingHandler{}
		previous := slog.Default()
		slog.SetDefault(slog.New(capture))
		t.Cleanup(func() { slog.SetDefault(previous) })

		if err := s.Construction.Logged(t, nil); err != nil {
			t.Fatalf("opening with no logger: %v", err)
		}
		if records := capture.text(); records != "" {
			t.Errorf("a store opened with no logger wrote to the default one:\n%s", records)
		}
	})
}

// capturingHandler keeps every record written through it, keys and values
// together.
//
// The formatted line would answer a different question. The rule is about what
// reaches an attribute, and a handler that dropped one while rendering it would
// make a broken check pass.
type capturingHandler struct {
	mu      sync.Mutex
	written strings.Builder
}

// Enabled reports true for everything, because a record this check would miss
// is a record a program with debug logging on would see.
func (h *capturingHandler) Enabled(context.Context, slog.Level) bool { return true }

// Handle writes the record's message and every attribute into the buffer.
func (h *capturingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.written.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		h.written.WriteString(" ")
		h.written.WriteString(a.Key)
		h.written.WriteString("=")
		h.written.WriteString(a.Value.String())
		return true
	})
	h.written.WriteString("\n")
	return nil
}

// WithAttrs keeps the same buffer, so that a driver that groups its attributes
// is still read.
func (h *capturingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// WithGroup keeps the same buffer, for the reason WithAttrs does.
func (h *capturingHandler) WithGroup(string) slog.Handler { return h }

// text is everything captured.
func (h *capturingHandler) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.written.String()
}

// item1DeclaredLeaks holds every value a driver declared it cannot protect to
// still being one that needs protecting.
//
// It is the check written backwards, and that is the point of it. A leak in
// somebody else's type cannot be closed here and can only be documented, and a
// document about a leak that has since been fixed is worse than no document:
// the next reader believes an escape hatch is dangerous when it is not, and the
// warning stays in the driver's documentation for years. So the declaration is
// driven, and a run that can no longer find the credential fails and says what
// to do about it.
//
// It searches the same renderings the check beside it searches, through the
// same function, because a leak declared against a rendering nobody drives
// would be a declaration nothing could ever retire.
func item1DeclaredLeaks(t *testing.T, s Subject) {
	forms := printedForms(s.Construction.Secrets)

	for _, leak := range s.Construction.PrintsASecret {
		t.Run(leak.Name, func(t *testing.T) {
			if leak.Build == nil {
				t.Fatalf("%s is declared to print a credential and supplies nothing to build, so the declaration can never be retired", leak.Name)
			}
			if strings.TrimSpace(leak.Why) == "" {
				t.Fatalf("%s is declared to print a credential and says nothing about what keeps it in the open, and the reason is what the report prints", leak.Name)
			}
			renderings := renderingsOf(leak.Name, leak.Build(t))
			for _, r := range renderings {
				for _, form := range forms {
					if strings.Contains(r.text, form.text) {
						return
					}
				}
			}
			t.Errorf("%s is declared to print a credential and prints none in any of the %d renderings driven here; if the library behind it has stopped keeping the credential where a printer reaches it then this is good news, and the declaration is to be deleted and the value moved into the list the check beside this one drives",
				leak.Name, len(renderings))
		})
	}
}

// renderingsOf returns every text a program can get a value out of: package
// fmt's verbs, both standard log/slog handlers and the JSON encoder.
//
// The two printing checks share it and have to. One requires that no credential
// appears in any of these and the other requires that one still does, and two
// lists that had drifted apart would let a driver declare a leak against a
// rendering nothing drives, which is a declaration no run could ever retire.
func renderingsOf(name string, value any) []rendering {
	verbs := printingVerbs()
	if hasAddress(value) {
		verbs = append(verbs, addressVerbs()...)
	}
	out := make([]rendering, 0, len(verbs)+3)
	for _, verb := range verbs {
		out = append(out, rendering{what: name + " formatted with " + verb, text: fmt.Sprintf(verb, value)})
	}
	for _, logged := range loggedForms(value) {
		out = append(out, rendering{what: name + " logged through " + logged.what, text: logged.text})
	}
	if encoded, ok := marshalledForm(value); ok {
		out = append(out, rendering{what: name + " marshalled by encoding/json", text: encoded})
	}
	return out
}

// marshalledForm encodes a value as JSON and reports whether anything was
// written.
//
// It is the third way out of a program, beside a printer and a logger, and it
// is the one neither of the others covers: package encoding/json consults
// String, GoString, Format and LogValue for nothing at all. It walks the
// exported fields, writes a password as a string and key material as base64,
// and a program that dumps its configuration at startup as JSON has written
// both. A value the encoder refuses is reported as nothing written, because
// nothing was.
func marshalledForm(value any) (string, bool) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", false
	}
	return string(encoded), true
}

// printedForm is one rendering of one credential.
type printedForm struct {
	// secret is the credential's index in the list the driver named, so that a
	// failure says which credential leaked without quoting it.
	secret int
	// what names the rendering, so that a failure says whether the credential
	// appeared as its text or as the bytes behind it.
	what string
	// text is what a printer would have to contain for this to be a leak.
	text string
}

// assertNoPrintedSecret fails when a rendering carries a credential in any of
// the forms a printer can produce.
//
// It reports the credential's index and the form rather than the credential,
// for the reason [assertNoSecret] does: a test log is read by more people than
// a production log and the telemetry contract does not stop at production.
//
// The first matching form is reported and the rest are not. One leak matches
// many of them, because the forms of one credential are renderings of the same
// bytes and several coincide, and a value that leaked under every verb would
// otherwise bury the rest of the run under a thousand lines saying the same
// thing.
func assertNoPrintedSecret(t *testing.T, what, text string, forms []printedForm) {
	t.Helper()
	for _, form := range forms {
		if strings.Contains(text, form.text) {
			t.Errorf("%s contains the credential at index %d of the secrets the driver named, %s",
				what, form.secret, form.what)
			return
		}
	}
}

// printedForms returns every rendering a printer or an encoder can give a
// credential.
//
// The forms are derived from the verbs the check drives rather than written
// down, and that is the whole of what keeps this honest. The list used to be
// written down and it was short twice: once of the base64 an encoder writes,
// found only because a type with no MarshalJSON passed by writing a credential
// in a form nothing searched for, and once of the unbroken run of hexadecimal
// digits %x and %X give, with both of those verbs in the driven list the whole
// time. Reading the list of unmatched renderings afterwards showed the hole was
// wider than either: a credential held as bytes is written as spaced characters
// by %c, as code points by %U, in binary by %b, in octal by %o and %O, and as a
// list of package fmt's own element-by-element reports by every floating point
// verb. Every one of those is the credential, legibly, in a log.
//
// So each verb is applied to the credential as text and to the bytes behind it,
// which are the two shapes a driver holds one in, and what comes out is what a
// search has to find. A field of a struct is printed with the verb the printer
// was given, so the text this produces for a verb is the text that verb writes
// for that field.
//
// Five forms are not a verb's whole output and are here beside them. The
// base64 is what package encoding/json writes bytes as and no verb produces it.
// The braced list is the %#v one with the type in front of it removed, because
// that type is not the same in the two places it appears: a byte slice printed
// on its own says []byte and the same slice printed as a struct's field says
// []uint8, so the derived form would match one and miss the other. The
// Go-quoted form is %q with its own quotes removed, because a handler that
// quotes puts the quotes round the line rather than round the credential. The
// last two are what the two JSON encoders write a credential held as a string
// as, which is not its own text once it holds a character either of them
// escapes; [jsonStringForms] says which characters and why there are two.
//
// %T is the one verb left out, and it has to be: it renders any string as
// "string" and any byte slice as "[]uint8", which are not the credential and
// which appear in almost any rendering of anything. Package fmt answers that
// verb from the operand's type before it consults a method at all, and a type
// name is not a secret. The test beside this one holds that exclusion to being
// the only one.
func printedForms(secrets []string) []printedForm {
	verbs := formVerbs()
	out := make([]printedForm, 0, (2*len(verbs)+5)*len(secrets))
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		for _, verb := range verbs {
			out = append(out,
				printedForm{secret: i, what: "as " + verb + " of its text", text: fmt.Sprintf(verb, secret)},
				printedForm{secret: i, what: "as " + verb + " of the bytes behind it", text: fmt.Sprintf(verb, []byte(secret))})
		}
		braced := fmt.Sprintf("%#v", []byte(secret))
		if at := strings.IndexByte(braced, '{'); at >= 0 {
			braced = braced[at:]
		}
		out = append(out,
			printedForm{secret: i, what: "as the braced list of hexadecimal bytes behind it", text: braced},
			printedForm{secret: i, what: "as the base64 an encoder writes bytes as", text: base64.StdEncoding.EncodeToString([]byte(secret))})
		// %q with its own quotes taken off, for the reason the braced list has
		// its type taken off. The text handler of log/slog quotes a value that
		// needs quoting, and what it writes then is the escaped text inside
		// quotes of its own around something larger, rather than the quoted
		// string the verb produces. A credential holding a control character is
		// in neither its own text nor the whole %q form, and this is the shape
		// the handler really wrote it in.
		if quoted := fmt.Sprintf("%q", secret); len(quoted) > 2 {
			out = append(out, printedForm{
				secret: i,
				what:   "as the Go-quoted text inside quotes a handler put round something larger",
				text:   quoted[1 : len(quoted)-1],
			})
		}
		for _, escaped := range jsonStringForms(secret) {
			out = append(out, printedForm{secret: i, what: escaped.what, text: escaped.text})
		}
	}
	return out
}

// jsonStringForms returns what each of the two JSON encoders in play writes a
// credential as when it is a string.
//
// A form for each, because the two do not escape the same characters and
// neither writes the credential's own text once it holds one of them.
// [json.Marshal] replaces <, > and & with their \u escapes, which is the
// behaviour a reader demonstrated with a credential holding all three: it was
// written in full into a rendering that matched no form and the check read it
// as clean. The encoder log/slog's JSON handler uses turns that behaviour off
// and still escapes the quote, the backslash and the control characters, so a
// credential holding one of those is again in neither the text form nor the
// other encoder's.
//
// They are derived by running the encoders rather than by writing the escapes
// down, which is the discipline the rest of this function follows and for the
// same reason: a list of escapes written here would be this repository's
// opinion of what encoding/json does, and what is wanted is what it does.
//
// The surrounding quotes are removed because what a search needs is the text
// inside them: the credential is a field of something larger and the encoder
// writes the quotes around the field rather than around the credential.
func jsonStringForms(secret string) []rendering {
	out := make([]rendering, 0, 2)
	if escaped, ok := unquotedJSON(func(e *json.Encoder) { e.SetEscapeHTML(true) }, secret); ok {
		out = append(out, rendering{what: "as the string encoding/json writes, with the escapes it gives <, > and &", text: escaped})
	}
	if escaped, ok := unquotedJSON(func(e *json.Encoder) { e.SetEscapeHTML(false) }, secret); ok {
		out = append(out, rendering{what: "as the string a JSON encoder writes when it leaves <, > and & alone, which is the one log/slog uses", text: escaped})
	}
	return out
}

// unquotedJSON encodes a string with the encoder the caller configures and
// returns it without its surrounding quotes.
//
// A value the encoder refuses is reported as nothing produced rather than as an
// empty form, because an empty form is contained in every text and would make
// every rendering look like a leak.
func unquotedJSON(configure func(*json.Encoder), secret string) (string, bool) {
	var buf strings.Builder
	encoder := json.NewEncoder(&buf)
	configure(encoder)
	if err := encoder.Encode(secret); err != nil {
		return "", false
	}
	// Encode writes a newline after the value, which is the encoder's
	// framing rather than part of what it wrote for the string.
	written := strings.TrimSuffix(buf.String(), "\n")
	if len(written) < 2 || written[0] != '"' || written[len(written)-1] != '"' {
		return "", false
	}
	inner := written[1 : len(written)-1]
	if inner == "" {
		return "", false
	}
	return inner, true
}

// formVerbs are the verbs a credential's renderings are derived from, which is
// every verb the check drives except the one that renders a type name.
func formVerbs() []string {
	driven := printingVerbs()
	out := make([]string, 0, len(driven))
	for _, verb := range driven {
		if !strings.ContainsRune(verb, 'T') {
			out = append(out, verb)
		}
	}
	return out
}

// rendering is one text a program can get a value out of, and what produced it.
//
// The name is what a failure quotes, and it is the whole of what a failure may
// quote: the text is the thing under suspicion of carrying a credential.
type rendering struct {
	what string
	text string
}

// loggedForms logs a value through both standard handlers and returns what each
// wrote.
//
// Both, because they fail differently. The text handler formats an arbitrary
// value with %+v, so it inherits everything the verbs inherit; the JSON handler
// marshals it instead, so a field a struct tag never hid is written as JSON
// whatever String and GoString say. A driver that redacted only for fmt passes
// one and fails the other.
func loggedForms(value any) []rendering {
	var text, structured strings.Builder
	options := &slog.HandlerOptions{Level: slog.LevelDebug}
	slog.New(slog.NewTextHandler(&text, options)).Info("printed", "value", value)
	slog.New(slog.NewJSONHandler(&structured, options)).Info("printed", "value", value)
	return []rendering{
		{what: "a text handler", text: text.String()},
		{what: "a JSON handler", text: structured.String()},
	}
}

// item1Bounded measures the health check against the bound the driver declares.
func item1Bounded(t *testing.T, s Subject) {
	start := time.Now()
	store, err := s.Construction.Unreachable(t)
	took := time.Since(start)
	if store != nil {
		closeStore(t, store)
	}
	if err == nil {
		t.Error("a store opened against an address that cannot answer, so the health check did not happen")
	}
	// The bound is what the driver promised, and a health check that overruns
	// it holds up every process that starts with this store in it.
	if limit := s.Construction.Bound + s.Construction.Bound/2; took > limit {
		t.Errorf("the constructor took %v against an unreachable address, beyond its declared bound of %v",
			took, s.Construction.Bound)
	}
}

// assertNoSecret fails when text carries one of the values the driver named as
// a credential.
//
// The failure names the secret's position rather than the secret, because a
// test log is read by more people than a production log and the telemetry contract does not
// stop at production.
// withoutSecrets replaces every credential the driver named with a marker, so
// that a failure may quote an error without putting a password in a test log.
//
// A test log is read by more people than a production log and is kept in more
// places, which is why [assertNoSecret] names the index of a credential rather
// than the credential. A failure message that quotes the error it is about has
// the same obligation: the message is most useful when it carries the text, and
// the text is exactly where the password is.
func withoutSecrets(text string, secrets []string) string {
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, "<secret "+strconv.Itoa(i)+">")
	}
	return text
}

func assertNoSecret(t *testing.T, what, text string, secrets []string) {
	t.Helper()
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		if strings.Contains(text, secret) {
			t.Errorf("%s contains the credential at index %d of the secrets the driver named", what, i)
		}
	}
}

// namedOperation is one call the context table drives.
type namedOperation struct {
	name string
	// call performs the operation and returns its error.
	call func(ctx context.Context) error
	// stream is true for an operation that yields a sequence rather than
	// returning once, which is honoured by ending rather than by failing.
	stream bool
	// yielded reports how many entries a stream produced, which is what
	// decides whether a cancelled enumeration did work it should not have.
	yielded func() int
}

// blockingOperations returns every operation of a store that can block, in the
// shape the context table drives them.
//
// It is built from the store's own feature set rather than from a list written
// here, so a driver that implements one more optional interface is asked about
// one more operation without anybody remembering to add it.
func blockingOperations(st iqkvs.Store) []namedOperation {
	f := iqkvs.FeaturesOf(st)
	ops := []namedOperation{
		{name: "Get", call: func(ctx context.Context) error { _, _, err := st.Get(ctx, "k"); return err }},
		{name: "Set", call: func(ctx context.Context) error { return st.Set(ctx, "k", []byte("v")) }},
		{name: "Delete", call: func(ctx context.Context) error { return st.Delete(ctx, "k") }},
	}

	if r, ok := f.AppendReader(); ok {
		ops = append(ops, namedOperation{name: "Append", call: func(ctx context.Context) error {
			_, _, err := r.Append(ctx, "k", nil)
			return err
		}})
	}
	if r, ok := f.ImmutableReader(); ok {
		ops = append(ops, namedOperation{name: "GetString", call: func(ctx context.Context) error {
			_, _, err := r.GetString(ctx, "k")
			return err
		}})
	}
	if w, ok := f.StringWriter(); ok {
		ops = append(ops, namedOperation{name: "SetString", call: func(ctx context.Context) error {
			return w.SetString(ctx, "k", "v")
		}})
	}
	if w, ok := f.TTLWriter(); ok {
		ops = append(ops, namedOperation{name: "SetTTL", call: func(ctx context.Context) error {
			return w.SetTTL(ctx, "k", []byte("v"), time.Hour)
		}})
	}
	if w, ok := f.Toucher(); ok {
		ops = append(ops, namedOperation{name: "Touch", call: func(ctx context.Context) error {
			_, err := w.Touch(ctx, "k", time.Hour)
			return err
		}})
	}
	if w, ok := f.Persister(); ok {
		ops = append(ops, namedOperation{name: "Persist", call: func(ctx context.Context) error {
			_, err := w.Persist(ctx, "k")
			return err
		}})
	}
	if w, ok := f.GetToucher(); ok {
		ops = append(ops, namedOperation{name: "GetAndTouch", call: func(ctx context.Context) error {
			_, _, err := w.GetAndTouch(ctx, "k", time.Hour)
			return err
		}})
	}
	if r, ok := f.ExpirationReader(); ok {
		ops = append(ops, namedOperation{name: "Expiration", call: func(ctx context.Context) error {
			_, err := r.Expiration(ctx, "k")
			return err
		}})
	}
	if r, ok := f.Exister(); ok {
		ops = append(ops, namedOperation{name: "Exists", call: func(ctx context.Context) error {
			_, err := r.Exists(ctx, "k")
			return err
		}})
	}
	if w, ok := f.ConditionalWriter(); ok {
		ops = append(ops,
			namedOperation{name: "Create", call: func(ctx context.Context) error {
				_, err := w.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			}},
			namedOperation{name: "Replace", call: func(ctx context.Context) error {
				_, err := w.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			}})
	}
	if r, ok := f.VersionedReader(); ok {
		ops = append(ops, namedOperation{name: "GetVersioned", call: func(ctx context.Context) error {
			_, _, err := r.GetVersioned(ctx, "k")
			return err
		}})
	}
	if r, ok := f.NumericVersion(); ok {
		ops = append(ops, namedOperation{name: "Revision", call: func(ctx context.Context) error {
			_, _, err := r.Revision(ctx, "k")
			return err
		}})
	}
	if w, ok := f.CompareAndSwapper(); ok {
		ops = append(ops,
			namedOperation{name: "CompareAndSwap", call: func(ctx context.Context) error {
				_, _, err := w.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
				return err
			}},
			namedOperation{name: "CompareAndDelete", call: func(ctx context.Context) error {
				_, err := w.CompareAndDelete(ctx, "k", iqkvs.Version{})
				return err
			}})
	}
	if w, ok := f.ValueCompareAndSwapper(); ok {
		ops = append(ops, namedOperation{name: "CompareAndSwapValue", call: func(ctx context.Context) error {
			_, err := w.CompareAndSwapValue(ctx, "k", []byte("old"), []byte("new"), iqkvs.WriteOptions{})
			return err
		}})
	}
	if c, ok := f.Counter(); ok {
		ops = append(ops, namedOperation{name: "Increment", call: func(ctx context.Context) error {
			_, err := c.Increment(ctx, "counter", 1, 0)
			return err
		}})
	}
	if w, ok := f.Swapper(); ok {
		ops = append(ops, namedOperation{name: "Swap", call: func(ctx context.Context) error {
			_, _, err := w.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}})
	}
	if r, ok := f.BatchReader(); ok {
		ops = append(ops, namedOperation{name: "GetMany", call: func(ctx context.Context) error {
			_, err := r.GetMany(ctx, []string{"k"}, nil)
			return err
		}})
	}
	if w, ok := f.BatchWriter(); ok {
		ops = append(ops,
			namedOperation{name: "SetMany", call: func(ctx context.Context) error {
				return w.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
			}},
			namedOperation{name: "DeleteMany", call: func(ctx context.Context) error {
				return w.DeleteMany(ctx, []string{"k"})
			}})
	}
	if w, ok := f.AtomicBatcher(); ok {
		ops = append(ops,
			namedOperation{name: "AtomicSetMany", call: func(ctx context.Context) error {
				return w.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
			}},
			namedOperation{name: "AtomicDeleteMany", call: func(ctx context.Context) error {
				return w.AtomicDeleteMany(ctx, []string{"k"})
			}})
	}
	if w, ok := f.Transactor(); ok {
		ops = append(ops, namedOperation{name: "Txn", call: func(ctx context.Context) error {
			return w.Txn(ctx, func(iqkvs.Tx) error { return nil })
		}})
	}
	if im, ok := f.Imager(); ok {
		ops = append(ops,
			namedOperation{name: "SaveImage", call: func(ctx context.Context) error {
				return im.SaveImage(ctx, io.Discard)
			}},
			// The image offered here is empty. A store that honours the
			// context refuses before it reads anything, and one that does not
			// reaches a reader holding nothing, which the portable API contract says leaves
			// the store as it was, so the table can ask this question without
			// destroying the store it is asking about.
			namedOperation{name: "LoadImage", call: func(ctx context.Context) error {
				return im.LoadImage(ctx, strings.NewReader(""))
			}})
	}
	if r, ok := f.Viewer(); ok {
		ops = append(ops, namedOperation{name: "View", call: func(ctx context.Context) error {
			_, err := r.View(ctx, "k", func([]byte) error { return nil })
			return err
		}})
	}
	if r, ok := f.Sizer(); ok {
		ops = append(ops,
			namedOperation{name: "Len", call: func(ctx context.Context) error { _, err := r.Len(ctx); return err }},
			namedOperation{name: "Bytes", call: func(ctx context.Context) error { _, err := r.Bytes(ctx); return err }})
	}
	if w, ok := f.Clearer(); ok {
		ops = append(ops, namedOperation{name: "Clear", call: func(ctx context.Context) error { return w.Clear(ctx) }})
	}
	if w, ok := f.Flusher(); ok {
		ops = append(ops, namedOperation{name: "Flush", call: func(ctx context.Context) error { return w.Flush(ctx) }})
	}
	if w, ok := f.PrefixDeleter(); ok {
		ops = append(ops, namedOperation{name: "DeletePrefix", call: func(ctx context.Context) error {
			return w.DeletePrefix(ctx, "driver-report/")
		}})
	}
	if r, ok := f.PrefixCounter(); ok {
		ops = append(ops, namedOperation{name: "LenPrefix", call: func(ctx context.Context) error {
			_, err := r.LenPrefix(ctx, "driver-report/")
			return err
		}})
	}
	if p, ok := f.Pinger(); ok {
		ops = append(ops, namedOperation{name: "Ping", call: func(ctx context.Context) error { return p.Ping(ctx) }})
	}
	if sc, ok := f.Scanner(); ok {
		ops = append(ops, streamOperation("Scan", func(ctx context.Context, count *int) error {
			for _, err := range sc.Scan(ctx, iqkvs.ScanOptions{Limit: 1}) {
				if err != nil {
					return err
				}
				*count++
			}
			return nil
		}), streamOperation("Keys", func(ctx context.Context, count *int) error {
			for _, err := range sc.Keys(ctx, iqkvs.ScanOptions{Limit: 1}) {
				if err != nil {
					return err
				}
				*count++
			}
			return nil
		}))
	}
	if it, ok := f.IteratorScanner(); ok {
		ops = append(ops, namedOperation{name: "NewIterator", call: func(ctx context.Context) error {
			iter, err := it.NewIterator(ctx, iqkvs.ScanOptions{Limit: 1})
			if err != nil {
				return err
			}
			defer iter.Close()
			if iter.Next(ctx) {
				return iter.Err()
			}
			return iter.Err()
		}})
	}
	if w, ok := f.Watcher(); ok {
		ops = append(ops, streamOperation("Watch", func(ctx context.Context, count *int) error {
			for _, err := range w.Watch(ctx, iqkvs.WatchOptions{}) {
				if err != nil {
					return err
				}
				*count++
				return nil
			}
			return nil
		}))
	}
	return ops
}

// streamOperation wraps an enumeration so that the table can count what it
// yielded as well as what it returned.
func streamOperation(name string, fn func(ctx context.Context, count *int) error) namedOperation {
	count := 0
	return namedOperation{
		name:    name,
		stream:  true,
		call:    func(ctx context.Context) error { return fn(ctx, &count) },
		yielded: func() int { return count },
	}
}

// item2Cancellation drives every blocking operation with a context that was
// cancelled before the call.
func item2Cancellation(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	for _, op := range blockingOperations(st) {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			err := op.call(ctx)
			if op.stream {
				// A stream honours cancellation by ending and by doing
				// nothing, which is what a caller sees. Requiring an error as
				// well would fail a correct implementation that simply stops.
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("the cancelled enumeration failed with %v, which does not wrap context.Canceled", err)
				}
				if op.yielded() != 0 {
					t.Errorf("the enumeration yielded %d entries although its context was cancelled before it started", op.yielded())
				}
				return
			}
			if err == nil {
				t.Fatal("the operation succeeded with a context that was cancelled before the call")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("the operation failed with %v, which does not wrap context.Canceled", err)
			}
		})
	}
}

// item2Deadline drives every blocking operation with a deadline that has
// already passed.
func item2Deadline(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	for _, op := range blockingOperations(st) {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()

			err := op.call(ctx)
			if op.stream {
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("the enumeration failed with %v, which does not wrap context.DeadlineExceeded", err)
				}
				if op.yielded() != 0 {
					t.Errorf("the enumeration yielded %d entries although its deadline had passed", op.yielded())
				}
				return
			}
			if err == nil {
				t.Fatal("the operation succeeded with a deadline that had already passed")
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the operation failed with %v, which does not wrap context.DeadlineExceeded", err)
			}
		})
	}
}

// item2SendsNothing checks the half of item 2 that is about the backend rather
// than about the caller: a call cancelled before it starts must not have been
// sent.
func item2SendsNothing(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	live := t.Context()
	if err := st.Set(live, "driver-report/kept", []byte("kept")); err != nil {
		t.Fatalf("preparing the store: %v", err)
	}

	ctx, cancel := context.WithCancel(live)
	cancel()

	// The write must not happen, and neither must the delete. Observing both
	// matters: a driver that checks the context on the way in for writes and
	// not for deletes loses data rather than failing to store it.
	_ = st.Set(ctx, "driver-report/never-written", []byte("v"))
	_ = st.Delete(ctx, "driver-report/kept")

	switch _, found, err := st.Get(live, "driver-report/never-written"); {
	case err != nil:
		t.Fatalf("reading back: %v", err)
	default:
		if found {
			t.Error("a write whose context was cancelled before the call was performed anyway")
		}
	}
	switch _, found, err := st.Get(live, "driver-report/kept"); {
	case err != nil:
		t.Fatalf("reading back: %v", err)
	default:
		if !found {
			t.Error("a delete whose context was cancelled before the call was performed anyway")
		}
	}
}

// item3CloseTwice checks that the second Close is not a failure.
func item3CloseTwice(t *testing.T, s Subject) {
	st := s.Factory(t)
	if err := iqkvs.Close(st); err != nil {
		t.Fatalf("the first Close failed: %v", err)
	}
	// Idempotent means the second call is not an error. A caller with a
	// deferred Close and an explicit one is the ordinary case, not a defect.
	if err := iqkvs.Close(st); err != nil {
		t.Errorf("the second Close returned %v, so Close is not idempotent", err)
	}
}

// item3CloseConcurrently closes one store from several goroutines.
func item3CloseConcurrently(t *testing.T, s Subject) {
	st := s.Factory(t)

	const closers = 8
	var wg sync.WaitGroup
	errs := make([]error, closers)
	start := make(chan struct{})
	for i := range closers {
		wg.Go(func() {
			<-start
			errs[i] = iqkvs.Close(st)
		})
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent Close number %d returned %v", i, err)
		}
	}
}

// item3CloseInFlight closes a store while operations are running and counts
// what is left behind.
func item3CloseInFlight(t *testing.T, s Subject) {
	// The runtime opens the descriptors its poller uses the first time the
	// process arms a timer, and keeps them. The sleeps below arm one, so in a
	// process that has armed none yet, as a test binary run with no timeout
	// has not, they would be counted as the store's. One is armed here first.
	time.Sleep(time.Millisecond)
	before := resourceCounts(s.OpenConnections)

	st := s.Factory(t)

	const workers = 4
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range workers {
		wg.Go(func() {
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Every outcome here is acceptable except a panic or a hang:
				// an operation racing Close either happens or is refused.
				_ = st.Set(ctx, "driver-report/in-flight", []byte("v"))
				_, _, _ = st.Get(ctx, "driver-report/in-flight")
			}
		})
	}

	time.Sleep(5 * time.Millisecond)
	if err := iqkvs.Close(st); err != nil {
		t.Errorf("Close with operations in flight returned %v", err)
	}
	close(stop)
	wg.Wait()

	// A goroutine on its way out is not a leak, so the counts are given a
	// moment to settle before they are believed.
	after := before
	settled := waitFor(2*time.Second, func() bool {
		after = resourceCounts(s.OpenConnections)
		return describeLeak(before, after) == ""
	})
	if !settled {
		t.Errorf("after Close %s", describeLeak(before, after))
	}
}

// item3Borrowed checks that a client the caller lent the store is still the
// caller's after Close.
func item3Borrowed(t *testing.T, s Subject) {
	store, usable := s.Borrowed(t)
	if store == nil || usable == nil {
		t.Fatal("the borrowed-client hook returned nothing to check")
	}
	if !usable() {
		t.Fatal("the lent client was already unusable before Close")
	}
	if err := iqkvs.Close(store); err != nil {
		t.Errorf("closing a store over a borrowed client returned %v", err)
	}
	// This is the mechanisable half of the ownership rule: New borrows, so
	// Close must leave the caller's client exactly as it found it.
	if !usable() {
		t.Error("Close closed a client the store had only borrowed, which leaves the caller holding a dead handle")
	}
}

// resources is what a leak check counts on either side of a Close.
//
// the driver report's third item names four things to count and this counts three of
// them. Connections are counted only when the driver hands over a count,
// because nothing portable can see a driver's pool, and pending timers are not
// counted at all: the runtime publishes no live timer count, so a leaked timer
// that holds neither a goroutine nor a descriptor is invisible here. Both gaps
// are printed beside the item rather than left for a reader to discover.
type resources struct {
	goroutines  int
	descriptors int
	// connections is what the driver's own counter said, and stays zero on
	// both readings when the driver supplied none.
	connections int
}

// resourceCounts reads the counts the platform and the driver will give.
//
// File descriptors are counted where the platform exposes them and reported as
// zero where it does not, because a count that is silently wrong is worse than
// one that is visibly absent.
func resourceCounts(connections func() int) resources {
	r := resources{goroutines: runtime.NumGoroutine(), descriptors: openDescriptors()}
	if connections != nil {
		r.connections = connections()
	}
	return r
}

// describeLeak names the resource that did not come back, or nothing when
// every count returned to where it started.
//
// It names one resource rather than printing three numbers because a reader of
// the failure has to know which of them to go and look for, and a line holding
// all three sends them to read the check instead.
func describeLeak(before, after resources) string {
	switch {
	case after.goroutines > before.goroutines:
		return "the process holds " + strconv.Itoa(after.goroutines) + " goroutines against " +
			strconv.Itoa(before.goroutines) + " before the store was opened"
	case after.descriptors > before.descriptors:
		return "the process holds " + strconv.Itoa(after.descriptors) + " file descriptors against " +
			strconv.Itoa(before.descriptors) + " before the store was opened"
	case after.connections > before.connections:
		return "the driver counts " + strconv.Itoa(after.connections) + " open connections against " +
			strconv.Itoa(before.connections) + " before the store was opened"
	default:
		return ""
	}
}

// item4Nestings runs the conformance suite under each of the four wrappers
// the driver report names.
//
// They are one call rather than four tests in every driver because the item is
// one item: a driver that passes three of them and forgets the fourth has not
// done item 4, and the forgetting is invisible when each nesting is a separate
// test somebody adds by hand.
func item4Nestings(t *testing.T, s Subject) { Nestings(t, s) }

// Nestings runs the conformance suite under the four wrappers the driver report's
// fourth item names, from one call.
//
// It is exported because a driver's container table needs the same four, and
// every one of them was hand-rolling three and forgetting the typed one. The
// item is one item: a driver that passes three nestings and forgets the fourth
// has not done item 4, and the forgetting is invisible when each nesting is a
// test somebody adds by hand against a server. The in-process report reaches it
// through the item; a table that talks to a container reaches it through here.
//
// The subject's Factory is called once per case, as the suite requires, so a
// factory that opens against a real server opens one per case.
func Nestings(t *testing.T, s Subject) {
	t.Run("Prefix", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(s.Factory(tb), "driver-report")
		}, s.Conformance...)
	})

	t.Run("Typed", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return newTypedBytes(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("TypedTransforming", func(t *testing.T) {
		// The same nesting over a codec that changes the bytes, which is the
		// only path where the typed wrapper drops anything: counters, value
		// comparison, borrowed reads and images all go, because the backend can
		// no longer act on what it holds. Through the identity codec above the
		// drop set is empty, so a driver passing that nesting had none of
		// the codec contract's rules decided against it.
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return TypedTransforming(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("Emulate", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("Faulty", func(t *testing.T) {
		// No faults are injected. The question this nesting asks is whether
		// the store still keeps the contract through a wrapper that can fail
		// it, not whether the suite survives failures, which is the fault
		// table's question.
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return NewFaulty(s.Factory(tb), FaultConfig{Seed: 1})
		}, s.Conformance...)
	})
}

// item5ErrorText checks that no error a store produces carries the key or the
// value that provoked it.
//
// the error-classification contract makes this a rule and no suite checked it. It is generalised from
// the one driver that tested it for itself, because a rule tested in one driver
// is a rule the next driver breaks.
func item5ErrorText(t *testing.T, s Subject) {
	const key = "driver-report-key-that-must-not-be-logged"
	value := []byte("driver-report-value-that-must-not-be-logged")

	st := s.Factory(t)
	ctx := t.Context()
	desc := iqkvs.Inspect(st)

	var errs []error
	collect := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	// Each of these provokes a refusal without needing the store to be broken.
	//
	// The oversized value is skipped where the published limit is larger than
	// this test is willing to allocate. A limit is a number a driver may set
	// anywhere: driver/file publishes one of four gibibytes, being what its
	// envelope's length field can address, so materialising one byte more than
	// it would allocate and fill four gibibytes to provoke a refusal that the
	// oversized key and the other two probes below provoke for nothing. The
	// rule under test is that an error does not quote what provoked it, and it
	// is the same rule whichever refusal reaches it.
	if limit := desc.Limits.MaxValueBytes; limit > 0 && limit < errorTextValueCeiling {
		collect(st.Set(ctx, key, oversized(value, limit+1)))
	}
	if limit := desc.Limits.MaxKeyBytes; limit > 0 {
		collect(st.Set(ctx, strings.Repeat("k", limit+1), value))
	}
	if c, ok := iqkvs.FeaturesOf(st).Counter(); ok {
		// A counter over a value that is not a number is a refusal every
		// driver produces, and the value is exactly what it must not quote.
		collect(st.Set(ctx, key, value))
		_, err := c.Increment(ctx, key, 1, 0)
		collect(err)
	}

	// A closed store refuses everything, and the refusal is the one error every
	// driver produces.
	closeStore(t, st)
	collect(st.Set(ctx, key, value))
	_, _, err := st.Get(ctx, key)
	collect(err)

	if len(errs) == 0 {
		t.Fatal("nothing this check did produced an error, not even a write to a closed store, so there is no message to inspect")
	}
	for _, err := range errs {
		text := err.Error()
		// The message is quoted with the key and the value replaced where they
		// stand, the way [withoutSecrets] lets a failure quote an error that
		// carries a credential. Each of these fires exactly when the message
		// holds the caller's data, the error-classification contract puts a key and a value in the
		// same class as a credential, and a test log is read by more people
		// than a production log. Where in the message it appeared is what a
		// reader needs, and the marker stands in that place.
		masked := strings.ReplaceAll(text, key, "<the key>")
		masked = strings.ReplaceAll(masked, string(value), "<the value>")
		if strings.Contains(text, key) {
			t.Errorf("an error message contains the key, where this reads <the key>: %q", masked)
		}
		if strings.Contains(text, string(value)) {
			t.Errorf("an error message contains the value, where this reads <the value>: %q", masked)
		}
	}
}

// oversized returns a value larger than a limit, built from a recognisable
// pattern so that a leak of it into a message is unmistakable.
// errorTextValueCeiling is the largest published value limit this check will
// allocate one byte past.
//
// It is a bound on what a test may spend rather than a property of any store,
// and it is generous: a driver whose limit is under it has the oversized-value
// refusal exercised, and one whose limit is above it is held to the same rule
// by the oversized key, by a counter over a value that is not a number, and by
// a closed store, each of which provokes a refusal at no cost.
const errorTextValueCeiling = 1 << 20

func oversized(seed []byte, size int) []byte {
	out := make([]byte, 0, size)
	for len(out) < size {
		out = append(out, seed...)
	}
	return out[:size]
}

// item5MissIsNotAnError checks the rule that a miss is not a failure.
func item5MissIsNotAnError(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	value, found, err := st.Get(t.Context(), "driver-report/absent")
	if err != nil {
		t.Fatalf("reading an absent key failed with %v; a miss is not an error", err)
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		t.Error("a miss arrived as an *OpError")
	}
	if found || value != nil {
		t.Errorf("an absent key was reported as present with %q", value)
	}

	if e, ok := iqkvs.FeaturesOf(st).Exister(); ok {
		present, err := e.Exists(t.Context(), "driver-report/absent")
		if err != nil {
			t.Errorf("Exists on an absent key failed with %v; a miss is not an error", err)
		}
		if present {
			t.Error("Exists reported an absent key as present")
		}
	}
}

// item5CounterEncoding checks the clause of item 5 that is about what is
// stored rather than about what is returned.
//
// A counter is the one value whose representation a caller can depend on
// across backends, and only if the descriptor's declared encoding is the truth.
// A store that declares the portable decimal encoding and holds something else
// breaks every caller that reads a counter with an ordinary Get, and nothing
// else in the suite would notice.
func item5CounterEncoding(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	ctx := t.Context()
	d := iqkvs.Inspect(st)

	counter, ok := iqkvs.FeaturesOf(st).Counter()
	if !ok {
		t.Fatal("the descriptor advertises counters and the store implements none")
	}

	const key = "driver-report/counter"
	switch got, err := counter.Increment(ctx, key, 7, 0); {
	case err != nil:
		t.Fatalf("incrementing an absent counter: %v", err)
	default:
		if got != 7 {
			t.Errorf("incrementing an absent counter by seven gave %d", got)
		}
	}

	if d.CounterEncoding == iqkvs.DecimalASCII {
		value, found, err := st.Get(ctx, key)
		if err != nil || !found {
			t.Fatalf("reading the counter back gave %q, %v, %v", value, found, err)
		}
		if want := FormatCounter(7); string(value) != string(want) {
			t.Errorf("the counter is stored as %q and the descriptor declares the portable decimal encoding, which is %q",
				value, want)
		}
	}

	// A counter over something that is not a number is refused by name, so
	// that a caller can tell it from an outage.
	const text = "driver-report/not-a-number"
	if err := st.Set(ctx, text, []byte("this is not a number")); err != nil {
		t.Fatalf("writing a value that is not a number: %v", err)
	}
	if _, err := counter.Increment(ctx, text, 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing a value that is not a number gave %v rather than ErrNotAnInteger", err)
	}

	if d.CounterEncoding != iqkvs.DecimalASCII {
		return
	}
	// Overflow leaves the value alone, which is the property a caller relies
	// on when it retries.
	const edge = "driver-report/counter-at-the-edge"
	if err := st.Set(ctx, edge, FormatCounter(math.MaxInt64)); err != nil {
		t.Fatalf("writing a counter at the edge of the range: %v", err)
	}
	if _, err := counter.Increment(ctx, edge, 1, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("incrementing past the end of the range gave %v rather than ErrOverflow", err)
	}
	switch value, _, err := st.Get(ctx, edge); {
	case err != nil:
		t.Fatalf("reading the counter back: %v", err)
	default:
		if string(value) != string(FormatCounter(math.MaxInt64)) {
			t.Errorf("an overflow changed the stored value to %q", value)
		}
	}
}

// item6Complete checks that the descriptor states everything the driver report's sixth
// item lists. It takes a testing.TB rather than the *testing.T every check is
// run with, so that a test can hand it a recorder and prove it fails a
// descriptor it must refuse, which a real test could only show by failing.
func item6Complete(t testing.TB, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	d := iqkvs.Inspect(st)

	if d.Driver == "" {
		t.Error("the descriptor names no driver")
	}
	if d.Profile == iqkvs.ProfileUnknown {
		t.Error("the descriptor declares no profile")
	}
	if d.Retention == iqkvs.RetentionUnknown {
		t.Error("the descriptor declares no retention, so a caller cannot tell whether data disappears")
	}
	if d.Durability == iqkvs.DurabilityUnknown {
		t.Error("the descriptor declares no durability")
	}
	if d.Consistency == iqkvs.ConsistencyUnknown {
		t.Error("the descriptor declares no consistency")
	}
	if d.Atomicity == iqkvs.AtomicityUnknown {
		t.Error("the descriptor declares no atomicity scope")
	}
	if d.Ordering == iqkvs.OrderingUnknown {
		t.Error("the descriptor declares no ordering")
	}
	if d.Capabilities.Has(iqkvs.CapTTL) {
		if d.Expiration == iqkvs.ExpirationUnsupported {
			t.Error("the store accepts expiries and declares no expiration model")
		}
		if d.TTL.Resolution <= 0 {
			t.Error("the store accepts expiries and declares no precision for them")
		}
	}
	// Every field still speaking for a capability the set does not carry, not
	// only the expiry ones this started as. The rule is the core's, so a driver
	// is held to the same one the wrappers are built under rather than to a
	// copy of it here that could fall behind.
	for _, claim := range d.Claims() {
		t.Error(claim)
	}
	if d.Capabilities.Has(iqkvs.CapWatch) && d.Watch.Tier == iqkvs.WatchUnsupported {
		t.Error("the store has watches and declares no watch tier")
	}
	if d.Capabilities.Has(iqkvs.CapCounter) && d.CounterEncoding == iqkvs.CounterEncodingNone {
		t.Error("the store has counters and declares no counter encoding")
	}
	if d.Capabilities.Has(iqkvs.CapTxn) && d.TxnIsolation == iqkvs.TxnNone {
		t.Error("the store has transactions and declares no isolation")
	}

	// The scan descriptor, the capability bits and the ordering are three
	// statements about the same enumeration, and a caller reads whichever it
	// happens to look at. A program cannot tell whether any of them is true of
	// the backend, which is named as undecided beside the item, but it can
	// tell when they contradict each other, and a contradiction means at least
	// one of them is false. The rule is shared with the conformance suite's
	// Descriptor case; see [scanDisagreements].
	for _, disagreement := range scanDisagreements(d) {
		t.Error(disagreement)
	}

	// The limits are the other list item 6 names. Whether the numbers are the
	// backend's real ones is beyond a program, but section 4's rule about
	// them is not: a store that read nothing from the backend is publishing
	// limits it did not verify, and it owes the caller that admission rather
	// than a number presented as a fact.
	if !d.Probed && !d.Limits.ConfigDependent {
		t.Error("the store was not probed and its limits are not marked as depending on backend configuration, so it publishes as facts sizes it never read")
	}

	// The probed-or-unknown rule of section 4, from the other end: whatever
	// was not verified must be reported as unknown, and a strict requirement
	// must then refuse the store rather than proceed on an unverified claim.
	for _, e := range capabilityNames() {
		if !d.Capabilities.Has(e.capability) {
			continue
		}
		if d.SupportFor(e.capability) != iqkvs.Unknown {
			continue
		}
		if !d.Limits.ConfigDependent && !d.Probed {
			t.Errorf("%s is unknown, the store was not probed, and the limits are not marked as depending on backend configuration", e.name)
		}
		err := iqkvs.Require(st, iqkvs.Requirements{Capabilities: e.capability, Strict: true})
		if err == nil {
			t.Errorf("a strict requirement for %s was met although its support level is unknown", e.name)
		}
	}
}

// scanDisagreements returns each way a descriptor's statements about its
// enumeration contradict one another, for a store that enumerates.
//
// An order is stated three times, in [iqkvs.CapOrderedScan], in
// [iqkvs.ScanDescriptor.Ordered] and in the descriptor's [iqkvs.Ordering], and a
// single point in time twice, in [iqkvs.CapConsistentScan] and in
// [iqkvs.ScanDescriptor.Snapshot]. [iqkvs.Require] reads the bits, a page
// renders the fields, and a store may be refused a range by one and promised it
// by the other. A store without enumeration is [iqkvs.Descriptor.Claims]'s to
// judge, which refuses the qualifier bits and any scan descriptor there.
//
// Two callers share it so that the rule has one copy: the sixth item of the
// driver report, and the conformance suite's Descriptor case, which runs
// over many stores no report covers, the null store and the fake withholding a
// qualifier among them. Both of those contradicted themselves. The suite's scan
// cases steer by these statements, so a store that does is held to whichever
// one the suite reads: the fake withholding the order was held to the order its
// scan descriptor still claimed. The null store's scan cases do not run,
// because its run skips every optional group, so only this rule reaches it.
func scanDisagreements(d iqkvs.Descriptor) []string {
	if !d.Capabilities.Has(iqkvs.CapScan) {
		return nil
	}
	var out []string
	ordered := d.Capabilities.Has(iqkvs.CapOrderedScan)
	switch {
	case ordered && !d.Scan.Ordered:
		out = append(out, "the store advertises an ordered scan and its scan descriptor says enumeration is unordered")
	case !ordered && d.Scan.Ordered:
		out = append(out, "the scan descriptor says enumeration is ordered and the store does not advertise an ordered scan")
	}
	switch {
	case d.Scan.Ordered && d.Ordering == iqkvs.Unordered:
		out = append(out, "the scan descriptor says enumeration is ordered and the descriptor's ordering is unordered, "+
			"so a caller cannot know what the order is")
	case !d.Scan.Ordered && (d.Ordering == iqkvs.Bytewise || d.Ordering == iqkvs.CustomOrder):
		out = append(out, "the descriptor's ordering is "+d.Ordering.String()+
			" and its scan descriptor says enumeration is unordered")
	}
	consistent := d.Capabilities.Has(iqkvs.CapConsistentScan)
	switch {
	case consistent && !d.Scan.Snapshot:
		out = append(out, "the store advertises a consistent scan and its scan descriptor says enumeration observes no point in time")
	case !consistent && d.Scan.Snapshot:
		out = append(out, "the scan descriptor says enumeration observes one point in time and the store does not advertise a consistent scan")
	}
	if d.Scan.Snapshot && (d.Scan.MayMiss || d.Scan.MayDuplicate) {
		out = append(out, "the scan descriptor claims one point in time and also that a key may be missed or yielded twice, "+
			"which cannot both be true")
	}
	return out
}

// item6Constant checks that the descriptor never changes and never talks to
// anything.
//
// Section 4 says Descriptor performs no input or output, and nothing checked
// it. A method that did perform input or output would have to do it against a
// backend, and a store that has been closed has no backend to reach, so a
// descriptor that is still the same value after Close is the strongest evidence
// a portable check can produce.
//
// Every read of the descriptor after the first is compared with the read
// before it. A difference across a write, a Ping or a Close is reported of that
// step, and one across two reads with nothing done between them as the two
// calls disagreeing. So each change is reported once, of where it happened:
// one a write made is not reported of the Ping and the Close after it as well,
// and one with nothing done is not reported of the next step.
func item6Constant(t *testing.T, s Subject) {
	st := s.Factory(t)

	last := iqkvs.Inspect(st)
	// reread reads the descriptor again and returns what differs from the read
	// before it, or "" if nothing does.
	reread := func() string {
		d := iqkvs.Inspect(st)
		diff := describeDescriptorDifference(last, d)
		last = d
		return diff
	}
	// steady rereads it with nothing done since the read before, so any
	// difference is the descriptor changing by itself.
	steady := func() {
		if diff := reread(); diff != "" {
			t.Errorf("two calls to Descriptor disagreed: %s", diff)
		}
	}
	steady()

	// Writing changes the store and must not change its description.
	steady()
	if err := st.Set(t.Context(), "driver-report/descriptor", []byte("v")); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if diff := reread(); diff != "" {
		t.Errorf("the descriptor changed after a write: %s", diff)
	}

	if p, ok := iqkvs.FeaturesOf(st).Pinger(); ok {
		// A Pinger may re-probe, and section 4 forbids it from writing what
		// it learns into the descriptor.
		steady()
		_ = p.Ping(t.Context())
		if diff := reread(); diff != "" {
			t.Errorf("Ping changed the descriptor, which section 4 forbids: %s", diff)
		}
	}

	steady()
	closeStore(t, st)
	if diff := reread(); diff != "" {
		t.Errorf("the descriptor changed after Close, so something in it depends on a live backend: %s", diff)
	}
}

// valueBeyondTheLimitIsUnaffordable says why item 7 cannot build a value one
// byte beyond the published limit on this machine, or nothing when it can.
//
// Large contiguous allocations can fail unrecoverably when the operating
// system commits their memory. The check must refuse unsafe allocations
// while reporting that a limit case was left untested.
//
// It is one function because two places act on its answer, the check that
// leaves the value half out and the report that says the half was left out,
// and the two must not disagree about when.
func valueBeyondTheLimitIsUnaffordable(d iqkvs.Descriptor) string {
	const ceiling = 1 << 30
	if runtime.GOOS != "windows" || d.Limits.MaxValueBytes < ceiling {
		return ""
	}
	return "that a value beyond the published limit of " + strconv.Itoa(d.Limits.MaxValueBytes) +
		" bytes is refused is not decided on Windows, which charges the whole of a value to the machine as it is allocated, " +
		"and a value that size is more than this check will ask of it; the key half of the item is decided as usual"
}

// item7Limits checks that a published limit is enforced by name.
func item7Limits(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	d := iqkvs.Inspect(st)
	ctx := t.Context()

	if limit := d.Limits.MaxKeyBytes; limit > 0 {
		err := st.Set(ctx, strings.Repeat("k", limit+1), []byte("v"))
		if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
			t.Errorf("a key one byte beyond the published limit gave %v rather than ErrKeyTooLarge", err)
		}
		if iqkvs.IsRetryable(err) {
			t.Error("the refusal of an oversized key is marked retryable, so a caller will send it again")
		}
	}
	if limit := d.Limits.MaxValueBytes; limit > 0 && valueBeyondTheLimitIsUnaffordable(d) == "" {
		err := st.Set(ctx, "driver-report/oversized", make([]byte, limit+1))
		if !errors.Is(err, iqkvs.ErrValueTooLarge) {
			t.Errorf("a value one byte beyond the published limit gave %v rather than ErrValueTooLarge", err)
		}
		if iqkvs.IsRetryable(err) {
			t.Error("the refusal of an oversized value is marked retryable, so a caller will send it again")
		}
	}
}

// item12Fuzz reads the driver's own test files and reports what it fuzzes.
//
// It decides two things that hold of every driver: that the package fuzzes
// something at all, and that a target the driver claims in another package is
// really there. A claim about another package is the half a reader cannot
// verify by looking at this one, which is why it is checked rather than
// repeated.
func item12Fuzz(t *testing.T, s Subject) {
	targets, err := FuzzTargetsIn(s.packageDir())
	if err != nil {
		t.Fatalf("reading the driver's package: %v", err)
	}
	if len(targets) == 0 {
		t.Fatal("the driver's package declares no fuzz target, and item 12 asks for one per parser it owns")
	}

	for _, elsewhere := range s.FuzzedElsewhere {
		dir := filepath.Join(s.packageDir(), elsewhere.Package)
		others, err := FuzzTargetsIn(dir)
		if err != nil {
			t.Fatalf("reading %s, which the driver says covers %s: %v", dir, elsewhere.Covers, err)
		}
		if !slices.Contains(others, elsewhere.Target) {
			t.Errorf("the driver says %s covers %s and there is no such target in %s",
				elsewhere.Target, elsewhere.Covers, dir)
		}
	}
}

// item12ConnectionString decides the half of item 12 that only a driver with a
// connection string owes.
//
// It runs against a package that publishes a grammar and against no other, so
// that a driver with nothing to parse is reported as owing nothing rather than
// as having passed. A driver whose connection string is parsed by the shared
// parser accounts for it by naming that target, which item12Fuzz has already
// checked exists.
func item12ConnectionString(t *testing.T, s Subject) {
	targets, err := FuzzTargetsIn(s.packageDir())
	if err != nil {
		t.Fatalf("reading the driver's package: %v", err)
	}
	if anyCovers(targets, "config", "dsn", "url", "connection") {
		return
	}
	for _, elsewhere := range s.FuzzedElsewhere {
		others, err := FuzzTargetsIn(filepath.Join(s.packageDir(), elsewhere.Package))
		if err != nil {
			t.Fatalf("reading the package the driver says covers %s: %v", elsewhere.Covers, err)
		}
		if slices.Contains(others, elsewhere.Target) {
			return
		}
	}
	t.Errorf("the package publishes a connection string grammar and no fuzz target reaches configuration or connection-string parsing; it declares %v and names %d targets in other packages",
		targets, len(s.FuzzedElsewhere))
}

// anyCovers reports whether any target's name mentions one of the words.
func anyCovers(targets []string, words ...string) bool {
	for _, target := range targets {
		lower := strings.ToLower(target)
		for _, word := range words {
			if strings.Contains(lower, word) {
				return true
			}
		}
	}
	return false
}

// item13Module checks what a driver module owes the workspace.
func item13Module(t *testing.T, s Subject) {
	complaints, err := CheckModule(s.packageDir())
	if err != nil {
		t.Fatalf("reading the driver's module: %v", err)
	}
	for _, complaint := range complaints {
		t.Error(complaint)
	}
}

// item11Overhead holds the driver to publishing the benchmark item 11 asks for.
//
// The complaints are the item's own clauses, one failure each, so a report says
// which half is missing rather than that the item failed. What was found is
// logged whether or not anything is missing, because the value of this check to
// a reader is the rows it names: an item that passes and says nothing sends
// somebody looking for the figures by hand.
func item11Overhead(t *testing.T, s Subject) {
	published, complaints, err := CheckOverheadBenchmark(s.packageDir(), s.Tier)
	if err != nil {
		t.Fatalf("reading what this repository publishes about %s: %v", s.Name, err)
	}
	t.Logf("published overhead: %s", published.Describe())
	for _, complaint := range complaints {
		t.Error(complaint)
	}
}

// item14Documentation checks the four things item 14 asks a driver to document.
func item14Documentation(t *testing.T, s Subject) {
	complaints, err := CheckDocumentation(filepath.Join(s.packageDir(), s.Doc))
	if err != nil {
		t.Fatalf("reading the driver's documentation: %v", err)
	}
	for _, complaint := range complaints {
		t.Error(complaint)
	}
}

// item15Mapping holds the conformance mapping document to the running store.
func item15Mapping(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	CheckMapping(t, st, filepath.Join(s.packageDir(), s.Mapping))
}

// packageDir is the directory the source checks read. It is always set by the
// time one of them runs, because a subject that named no package skips them.
func (s Subject) packageDir() string { return s.Package }

// capabilityName pairs a capability with the name the mapping document and the
// report use for it.
type capabilityName struct {
	capability iqkvs.Capability
	name       string
}

// capabilityNames returns every capability with its name.
//
// The names are the core package's own, taken from Capability.String so that a
// mapping document and a descriptor cannot drift apart over spelling. It is a
// function rather than a table for the reason the restriction on mutable package state gives.
func capabilityNames() []capabilityName {
	var out []capabilityName
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		name := bit.String()
		if strings.HasPrefix(name, "unnamed(") {
			continue
		}
		out = append(out, capabilityName{capability: bit, name: name})
	}
	return out
}

// capabilityByName returns the capability with that name, and whether there is
// one.
func capabilityByName(name string) (iqkvs.Capability, bool) {
	for _, e := range capabilityNames() {
		if e.name == name {
			return e.capability, true
		}
	}
	return 0, false
}

// Both source and publication checks read the same document independently.
const benchmarksDocument = "README.md"
