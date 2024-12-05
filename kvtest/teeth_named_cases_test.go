package kvtest_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// sayAll is the failure of each of tests, all saying says.
func sayAll(says string, tests ...string) []failure {
	out := make([]failure, len(tests))
	for i, test := range tests {
		out[i] = failure{test: test, says: says}
	}
	return out
}

// storeOf builds a case's store from a constructor that takes the embedded
// model, which is how most of the broken stores are made.
func storeOf[S iqkvs.Store](wrap func(broken) S) func(*kvtest.Model) iqkvs.Store {
	return func(m *kvtest.Model) iqkvs.Store { return wrap(broken{m}) }
}

func namedTeethCases() []namedTeethCase {
	every := []string{
		"Core", "Context", "Ownership", "Close", "TTL", "Exists", "Conditional", "Version", "ValueCAS", "Counter",
		"Swap", "Batch", "AtomicBatch", "Scan", "ScanAtARevision", "Size", "Clear", "View", "Txn", "Image",
		"PrefixDelete", "PrefixLen", "Flush", "Watch", "NegativeExpiry", "DeclaredDefaultExpiry",
	}
	write, read := errWriteRefused.Error(), errReadRefused.Error()
	withHourDefault := func(*kvtest.Clock) []kvtest.Option { return []kvtest.Option{kvtest.WithDefaultExpiry(time.Hour)} }
	boundedBy := func(mode boundMode) func(*kvtest.Clock) []kvtest.Option {
		return func(clock *kvtest.Clock) []kvtest.Option {
			return []kvtest.Option{kvtest.WithBoundedStore(func(_ testing.TB, maxEntries int64) iqkvs.Store {
				return newBounded(kvtest.NewModel(clock), maxEntries, mode)
			})}
		}
	}

	return []namedTeethCase{
		{
			name: "WritesFail", defect: "refuses every write through its interfaces with an error of its own",
			groups: every, options: withHourDefault,
			build: storeOf(func(b broken) writesFail { return writesFail{b} }),
			fails: append(sayAll(write,
				"Core/WriteThenRead", "Core/Overwrite", "Core/EmptyValueIsNotAMiss", "Core/NilValueIsStorable",
				"Core/KeysAreDistinct", "Core/LargeValue", "Ownership/StoreCopiesTheWrittenSlice",
				"Ownership/CallerOwnsTheReturnedSlice", "TTL/ValueExpires", "TTL/ExpiryNeverArrivesEarly",
				"TTL/PersistentWriteClearsAnExpiry", "TTL/ExpiryReplacesTheValueAndTheExpiry",
				"TTL/ExpirationReporting", "Exists", "Conditional/Create", "Conditional/PreserveTTL",
				"Version/VersionsChangeWithTheValue", "Version/CompareAndSwap", "Version/ForeignVersionIsRejected",
				"Version/CompareAndDelete", "Version/RevisionsIncrease", "ValueCAS", "Counter/StartsAtZero",
				"Counter/ReturnsThePostAddValue", "Counter/Decrements", "Counter/StoredAsDecimalText",
				"Counter/NonIntegerIsAnErrorNotAReset", "Counter/ExpiryAppliesOnlyOnCreation", "Swap",
				"Batch/GetManyAlignsWithItsInput", "Batch/SetManyAndDeleteMany", "AtomicBatch",
				"Scan/PrefixAndLimit", "Scan/LimitIsRespected", "Scan/KeysDoesNotRequireValues",
				"Scan/EarlyBreakIsSafe", "Scan/RangeBounds", "Scan/Ordered", "Scan/RefusesAWalkItDoesNotOffer",
				"Scan/Iterator", "Size", "Clear", "View", "Txn/CommitsEverythingOrNothing", "Txn/ReadsItsOwnWrites",
				"Txn/DeleteWithin", "Image", "PrefixDelete", "PrefixLen", "Flush",
				"Watch/DeliversDeletions", "Watch/SlowSubscriberNeverBlocksAWriter",
				"DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany", "DeclaredDefaultExpiry/AtomicSetMany",
				"DeclaredDefaultExpiry/Create", "DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap",
				"DeclaredDefaultExpiry/TxnSet", "DeclaredDefaultExpiry/Increment"),
				failure{"Core/DeleteIsIdempotent", "deleting an absent key returned an error: " + write},
				failure{"Context/CancelledBeforeStart", "a cancelled context produced " + write},
				failure{"Context/Deadline", "an expired deadline produced " + write},
				failure{"TTL/ZeroIsRejected", "SetTTL with a zero duration returned " + write},
				failure{"TTL/Touch", "touching an absent key: found=false err=" + write},
				failure{"TTL/Persist", "persisting an absent key: found=false err=" + write},
				failure{"TTL/GetAndTouch", "an absent key: found=false err=" + write},
				failure{"Conditional/Replace", "a false condition returned an error: " + write},
				failure{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "populating: " + write},
				failure{"Watch/DeliversChanges", "writing the subscription probe: " + write},
				failure{"Watch/AnEmptyValueIsPresentRatherThanAbsent", "writing the subscription probe: " + write},
				failure{"Watch/PrefixFilter", "writing the subscription probe: " + write},
				failure{"NegativeExpiry", "SetTTL with a negative expiry: " + write},
				failure{"NegativeExpiry", "Increment with a negative expiry: " + write},
				failure{"Close/OperationsAfterCloseReportItClearly", "a write to a closed store returned " + write},
			),
		},
		{
			name: "ReadsFail", defect: "refuses its reads with an error of its own",
			groups: every, options: withHourDefault,
			build: storeOf(func(b broken) readsFail { return readsFail{b} }),
			// Not every case that reads is here. A check that reads a key only to
			// confirm what a write did, and ignores the read's error, reports what
			// it saw, and over this store what it saw is nothing.
			fails: append(sayAll(read,
				"Core/WriteThenRead", "Core/Overwrite", "Core/EmptyValueIsNotAMiss", "Core/NilValueIsStorable",
				"Core/KeysAreDistinct", "Core/LargeValue", "Ownership/StoreCopiesTheWrittenSlice",
				"TTL/PersistentWriteClearsAnExpiry", "TTL/ExpiryReplacesTheValueAndTheExpiry",
				"TTL/ExpirationReporting", "Version/CompareAndSwap", "Version/CompareAndDelete",
				"Batch/GetManyAlignsWithItsInput", "Batch/GetManyAppendsToTheProvidedBuffer", "Batch/EmptyBatch",
				"Batch/SetManyAndDeleteMany", "Scan/PrefixAndLimit", "Scan/LimitIsRespected",
				"Scan/KeysDoesNotRequireValues", "Scan/Ordered", "Size", "View", "Image", "PrefixDelete", "PrefixLen",
				"NegativeExpiry", "DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany",
				"DeclaredDefaultExpiry/AtomicSetMany", "DeclaredDefaultExpiry/Create",
				"DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap", "DeclaredDefaultExpiry/TxnSet",
				"DeclaredDefaultExpiry/Increment"),
				failure{"Core/MissIsNotAnError", "reading an absent key returned an error: " + read},
				failure{"Core/DeleteIsIdempotent", "the key survived deletion: found=false err=" + read},
				failure{"Ownership/CallerOwnsTheReturnedSlice", "found=false err=" + read},
				failure{"TTL/ValueExpires", "the value was gone before its expiry: found=false err=" + read},
				failure{"TTL/ExpiryNeverArrivesEarly", "the value disappeared halfway through its expiry: found=false err=" + read},
				failure{"TTL/Touch", "the key expired despite being touched: found=false err=" + read},
				failure{"TTL/Persist", "a persisted key expired anyway: found=false err=" + read},
				failure{"TTL/GetAndTouch", "an absent key: found=false err=" + read},
				failure{"Exists", "an absent key: exists=false err=" + read},
				failure{"Conditional/PreserveTTL", "PreserveTTL did not keep the original expiry: found=false err=" + read},
				failure{"Version/VersionsChangeWithTheValue", "an absent key: found=false err=" + read},
				failure{"Version/RevisionsIncrease", "an absent key: found=false err=" + read},
				failure{"ValueCAS", "the refused swap created the key: found=false err=" + read},
				failure{"Counter/StoredAsDecimalText", "found=false err=" + read},
				failure{"Counter/ExpiryAppliesOnlyOnCreation", "the counter's expiry was refreshed by a later increment: found=false err=" + read},
				failure{"Scan/BoundedByDefault", "a scan with no limit returned " + read},
				failure{"Scan/EarlyBreakIsSafe", "the store is unusable after an abandoned scan: " + read},
				failure{"Scan/RangeBounds", "a range over an ordered store failed through Keys: " + read},
				failure{"Scan/RangeBounds", "a limited range over an ordered store failed through NewIterator: " + read},
				failure{"Scan/RefusesAWalkItDoesNotOffer", "answered one through Keys with 0 keys and " + read},
				failure{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through Scan with 0 keys and " + read},
				failure{"Scan/Iterator", "an unbounded iterator was created: " + read},
				failure{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "enumerating: " + read},
				failure{"Flush", `"a" after Flush: value="" found=false err=` + read},
				failure{"Close/OperationsAfterCloseReportItClearly", "a read from a closed store returned " + read},
			),
		},
		{
			name: "ErrorsLoseTheirCause", defect: "reports its errors as text that wraps nothing",
			groups: []string{"Context", "Close", "TTL", "Counter", "Version", "Scan", "View", "Txn", "NegativeExpiry"},
			build:  storeOf(func(b broken) losesTheCause { return losesTheCause{b} }),
			fails: []failure{
				{"Context/CancelledBeforeStart", "a cancelled context produced teeth: context canceled, which does not wrap context.Canceled"},
				{"Context/Deadline", "an expired deadline produced teeth: context deadline exceeded"},
				{"Close/OperationsAfterCloseReportItClearly", "which does not wrap ErrClosed"},
				{"Close/OperationsAfterCloseReportItClearly", "a read from a closed store returned teeth:"},
				{"TTL/ZeroIsRejected", "want ErrInvalidTTL"},
				{"Counter/NonIntegerIsAnErrorNotAReset", "want ErrNotAnInteger"},
				{"Counter/Overflow", "want ErrOverflow"},
				{"Version/ForeignVersionIsRejected", "want ErrInvalidVersion or a refusal"},
				{"Scan/BoundedByDefault", "want an argument error"},
				{"Scan/RefusesAWalkItDoesNotOffer", "answered one through Keys with 0 keys and teeth:"},
				{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through NewIterator with 0 keys and teeth:"},
				{"Scan/Iterator", "an unbounded iterator was created: teeth:"},
				{"View", "View returned teeth: from the callback, want the callback's own error"},
				{"Txn/CommitsEverythingOrNothing", "Txn returned teeth: deliberate, want the function's own error"},
				{"NegativeExpiry", "Create with a negative expiry: teeth:"},
				{"NegativeExpiry", "Replace with a negative expiry: teeth:"},
				{"NegativeExpiry", "CompareAndSwapValue with a negative expiry: teeth:"},
				{"NegativeExpiry", "Touch with a negative expiry: teeth:"},
				{"NegativeExpiry", "GetAndTouch with a negative expiry: teeth:"},
			},
		},
		{
			name: "PhantomHit", defect: "reports a key nobody wrote as found",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) phantomHit { return phantomHit{b} }),
			fails:  []failure{{"Core/MissIsNotAnError", "an absent key was reported as found"}},
		},
		{
			name: "DropsWrites", defect: "acknowledges every Set and keeps none",
			groups: []string{"Core", "Ownership"},
			build:  storeOf(func(b broken) dropsWrites { return dropsWrites{b} }),
			fails: []failure{
				{"Core/WriteThenRead", "a value written and read back was not found"},
				{"Core/EmptyValueIsNotAMiss", "a stored empty value was reported as absent"},
				{"Ownership/CallerOwnsTheReturnedSlice", "found=false err=<nil>"},
			},
		},
		{
			name: "KeepsTheFirstValue", defect: "keeps the first value Set to a key and acknowledges every later Set",
			groups: []string{"Core", "TTL"},
			build:  storeOf(func(b broken) keepsTheFirst { return keepsTheFirst{b} }),
			fails: []failure{
				{"Core/Overwrite", `read back "first" after overwriting`},
				{"TTL/PersistentWriteClearsAnExpiry", "a persistent write did not clear the earlier expiry"},
			},
		},
		{
			name: "EmptyValueIsDeleted", defect: "drops a value of no bytes",
			groups: []string{"Core", "ValueCAS"},
			build:  storeOf(func(b broken) emptyIsDeleted { return emptyIsDeleted{b} }),
			fails: []failure{
				{"Core/EmptyValueIsNotAMiss", "a stored empty value was reported as absent"},
				{"ValueCAS", "a stored value of no bytes did not match an old value of no bytes"},
			},
		},
		{
			name: "EmptyValueIsMarked", defect: "reads a value of no bytes back as a marker byte",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) emptyIsMarked { return emptyIsMarked{b} }),
			fails: []failure{
				{"Core/EmptyValueIsNotAMiss", `an empty value read back as "\x00"`},
				{"Core/NilValueIsStorable", `a nil value read back as "\x00"`},
			},
		},
		{
			name: "DeleteOfAbsentFails", defect: "reports deleting a key that is not there as an error",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) deleteOfAbsentFails { return deleteOfAbsentFails{b} }),
			fails: []failure{
				{"Core/DeleteIsIdempotent", "deleting an absent key returned an error: iqkvs: key not found"},
				{"Core/DeleteIsIdempotent", "deleting again returned an error: iqkvs: key not found"},
			},
		},
		{
			name: "SeparatorsFolded", defect: "stores keys differing only in their separator as one key",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) foldsSeparators { return foldsSeparators{b} }),
			fails:  []failure{{"Core/KeysAreDistinct", "keys are being confused with one another"}},
		},
		{
			name: "ValuesTruncated", defect: "keeps only half of the value limit it publishes of a value written with Set",
			groups: []string{"Core"},
			build:  storeOf(func(b broken) truncatesValues { return truncatesValues{b} }),
			// The case writes the published limit rather than its usual 64KiB,
			// so the size in the message is the limit.
			fails: []failure{{"Core/LargeValue", "a 8192-byte value came back changed (4096 bytes)"}},
		},
		{
			name: "WritesWhenCancelled", defect: "makes a write whose context was cancelled before it began",
			groups: []string{"Context"},
			build:  storeOf(func(b broken) writesWhenCancelled { return writesWhenCancelled{b} }),
			fails:  []failure{{"Context/CancelledBeforeStart", "an operation with a cancelled context was performed anyway"}},
		},
		{
			name: "KeepsTheCallersSlice", defect: "keeps the caller's slice rather than a copy",
			groups: []string{"Ownership"},
			build: storeOf(func(b broken) keepsTheCallersSlice {
				return keepsTheCallersSlice{broken: b, kept: map[string][]byte{}}
			}),
			fails: []failure{{"Ownership/StoreCopiesTheWrittenSlice", "after the caller reused their buffer"}},
		},
		{
			name: "HandsOutItsOwnSlice", defect: "returns the slice it holds rather than a copy",
			groups: []string{"Ownership"},
			build: storeOf(func(b broken) handsOutItsOwnSlice {
				return handsOutItsOwnSlice{broken: b, held: map[string][]byte{}}
			}),
			fails: []failure{{"Ownership/CallerOwnsTheReturnedSlice", "after the caller modified an earlier result"}},
		},
		{
			name: "CloseFails", defect: "fails every Close",
			groups: []string{"Core", "Close"},
			build:  storeOf(func(b broken) closeFails { return closeFails{b} }),
			fails: []failure{
				{"Core/WriteThenRead", "closing the store: teeth: the connection could not be released"},
				{"Close/IdempotentAndConcurrencySafe", "the first Close returned teeth: the connection could not be released"},
				{"Close/OperationsAfterCloseReportItClearly", "teeth: the connection could not be released"},
			},
		},
		{
			name: "SecondCloseFails", defect: "fails a Close after the first",
			groups: []string{"Close"},
			build: storeOf(func(b broken) secondCloseFails {
				return secondCloseFails{broken: b, closes: new(atomic.Int32)}
			}),
			fails: []failure{{"Close/IdempotentAndConcurrencySafe", "the second Close returned teeth: the pool is already closed"}},
		},
		{
			name: "ServesAfterClose", defect: "reports Close as done and goes on serving",
			groups: []string{"Close", "Scan"},
			build:  storeOf(func(b broken) servesAfterClose { return servesAfterClose{b} }),
			fails: []failure{
				{"Close/OperationsAfterCloseReportItClearly", "a write to a closed store succeeded"},
				{"Scan/SaysItIsClosedBeforeItRefusesAWalk", "answered through Keys with 0 keys and iqkvs: kvtest: scan: unsupported"},
			},
		},
		{
			name: "DeclaresWhatItLacks", defect: "advertises capabilities it has no method for",
			groups: []string{"TTL", "Counter", "Watch"},
			build:  func(m *kvtest.Model) iqkvs.Store { return coreOnly{m} },
			fails: []failure{
				{"TTL", "the descriptor advertises ttl but the store implements no method for it"},
				{"Counter", "the descriptor advertises counter but the store implements no method for it"},
				{"Watch", "the descriptor advertises watch but the store implements no method for it"},
			},
		},
		{
			name: "ImplementsWhatItDoesNotDeclare", defect: "implements Swap and leaves it out of its descriptor",
			groups: []string{"Swap"},
			build:  storeOf(func(b broken) swapUndeclared { return swapUndeclared{b} }),
			fails:  []failure{{"Swap", "the store implements swap but the descriptor does not advertise it"}},
		},
		{
			name: "ExpiryKept", defect: "keeps a key's expiry when an expiring write gives it a longer one",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) expiryKept { return expiryKept{b} }),
			fails:  []failure{{"TTL/ExpiryReplacesTheValueAndTheExpiry", "the second write's longer expiry was not applied"}},
		},
		{
			name: "AbsentHasNoExpiry", defect: "reports a key that is not there as persistent",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) absentHasNoExpiry { return absentHasNoExpiry{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "an absent key reported persistent"}},
		},
		{
			name: "PersistentHasAnExpiry", defect: "reports a key that never expires as expiring",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) persistentHasAnExpiry { return persistentHasAnExpiry{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "a key without an expiry reported scheduled"}},
		},
		{
			name: "RemainingInTheWrongUnit", defect: "reports the time left a thousand times too long",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) remainingInTheWrongUnit { return remainingInTheWrongUnit{b} }),
			fails:  []failure{{"TTL/ExpirationReporting", "Remaining = 16h40m0s for an expiry of 1m0s"}},
		},
		{
			name: "GetAndTouchReturnsNothing", defect: "touches a key and hands back no value",
			groups: []string{"TTL"},
			build:  storeOf(func(b broken) getAndTouchNoValue { return getAndTouchNoValue{b} }),
			fails:  []failure{{"TTL/GetAndTouch", `read back ""`}},
		},
		{
			name: "DefaultExpiryNotGiven", defect: "declares a default expiry and gives a plain write none",
			groups: []string{"TTL", "DeclaredDefaultExpiry"}, options: withHourDefault,
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: append(sayAll("reported persistent, so this path stores the entry for ever",
				"DeclaredDefaultExpiry/Set", "DeclaredDefaultExpiry/SetMany", "DeclaredDefaultExpiry/AtomicSetMany",
				"DeclaredDefaultExpiry/Create", "DeclaredDefaultExpiry/CompareAndSwap", "DeclaredDefaultExpiry/Swap",
				"DeclaredDefaultExpiry/TxnSet", "DeclaredDefaultExpiry/Increment"),
				failure{"TTL/ExpirationReporting", "a plain write to a store declaring a default expiry of 1h0m0s reported persistent"},
			),
		},
		{
			name: "DefaultExpiryShort", defect: "declares a default expiry of an hour and gives a plain write thirteen minutes",
			groups: []string{"TTL", "DeclaredDefaultExpiry"}, options: withHourDefault,
			build: storeOf(func(b broken) defaultExpiryShort { return defaultExpiryShort{b} }),
			// Only Set gives the short expiry; every other path gives none, which
			// the case above holds them to.
			fails: []failure{
				{"TTL/ExpirationReporting", "a plain write to a store declaring a default expiry of 1h0m0s is due to expire in 13m0s"},
				{"DeclaredDefaultExpiry/Set", "a write naming no expiry to a store declaring a default of 1h0m0s expires in 13m0s"},
			},
		},
		{
			name: "CreateDoesNothing", defect: "reports every create as not made",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) createDoesNothing { return createDoesNothing{b} }),
			fails:  []failure{{"Conditional/Create", "creating an absent key did not happen"}},
		},
		{
			name: "ConditionIsAnError", defect: "reports a create over an existing key as an error",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) conditionIsAnError { return conditionIsAnError{b} }),
			fails:  []failure{{"Conditional/Create", "a false condition returned an error: teeth: precondition failed"}},
		},
		{
			name: "ReplaceNeverReplaces", defect: "reports every replace as not made",
			groups: []string{"Conditional"},
			build:  storeOf(func(b broken) replaceNeverReplaces { return replaceNeverReplaces{b} }),
			fails:  []failure{{"Conditional/Replace", "replaced=false err=<nil>"}},
		},
		{
			name: "ZeroVersion", defect: "reads every key at the zero version",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) zeroVersion { return zeroVersion{b} }),
			fails: []failure{{
				"Version/VersionsChangeWithTheValue",
				"an existing key reported the zero version, which must never denote an existing key",
			}},
		},
		{
			name: "SwapReturnsTheZeroVersion", defect: "reports the zero version for a swap it made",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) swapReturnsZeroVersion { return swapReturnsZeroVersion{b} }),
			fails:  []failure{{"Version/CompareAndSwap", "a successful swap returned the zero version"}},
		},
		{
			name: "StaleVersionIsAnError", defect: "reports a swap against a stale version as an error",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) staleVersionIsAnError { return staleVersionIsAnError{b} }),
			fails:  []failure{{"Version/CompareAndSwap", "a stale version returned an error: teeth: precondition failed"}},
		},
		{
			name: "DeleteIgnoresTheVersion", defect: "deletes whatever version it is given",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) deleteIgnoresTheVersion { return deleteIgnoresTheVersion{b} }),
			fails:  []failure{{"Version/CompareAndDelete", "a stale version deleted the key"}},
		},
		{
			name: "DeleteNeverDeletes", defect: "refuses every conditional delete",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) deleteNeverDeletes { return deleteNeverDeletes{b} }),
			fails:  []failure{{"Version/CompareAndDelete", "the current version did not delete the key"}},
		},
		{
			name: "RevisionsRepeat", defect: "reports the same revision for every write",
			groups: []string{"Version"},
			build:  storeOf(func(b broken) revisionsRepeat { return revisionsRepeat{b} }),
			fails:  []failure{{"Version/RevisionsIncrease", "revision 1 did not increase past 1"}},
		},
		{
			name: "EmptyOldMatchesAbsent", defect: "reads an old value of no bytes as a request for the key to be absent",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) emptyOldMatchesAbsent { return emptyOldMatchesAbsent{b} }),
			fails: []failure{
				{"ValueCAS", "an absent key matched an old value of no bytes"},
				{"ValueCAS", "the refused swap created the key: found=true err=<nil>"},
			},
		},
		{
			name: "ValueSwapIgnoresTheOld", defect: "swaps whatever the key holds",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) valueSwapIgnoresTheOld { return valueSwapIgnoresTheOld{b} }),
			fails:  []failure{{"ValueCAS", "a mismatched old value was accepted"}},
		},
		{
			name: "ValueSwapNeverSwaps", defect: "refuses a swap against the value the key holds",
			groups: []string{"ValueCAS"},
			build:  storeOf(func(b broken) valueSwapNeverSwaps { return valueSwapNeverSwaps{b} }),
			fails:  []failure{{"ValueCAS", "swapped=false err=<nil>"}},
		},
		{
			name: "IncrementReturnsTheOld", defect: "returns a counter as it was before the addition",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) incrementReturnsTheOld { return incrementReturnsTheOld{b} }),
			fails: []failure{
				{"Counter/StartsAtZero", "incrementing an absent key by 5 returned 0"},
				{"Counter/ReturnsThePostAddValue", "Increment returned zero after adding one"},
			},
		},
		{
			name: "NonIntegerIsReset", defect: "starts a counter again over a value that is not a number",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) nonIntegerIsReset { return nonIntegerIsReset{b} }),
			fails: []failure{
				{"Counter/NonIntegerIsAnErrorNotAReset", "incrementing a non-integer returned <nil>, want ErrNotAnInteger"},
				{"Counter/NonIntegerIsAnErrorNotAReset", `the value became "1" after a refused increment`},
			},
		},
		{
			name: "OverflowWraps", defect: "lets a counter wrap around past the 64-bit maximum",
			groups: []string{"Counter"},
			build:  storeOf(func(b broken) overflowWraps { return overflowWraps{b} }),
			fails:  []failure{{"Counter/Overflow", "overflowing returned <nil>, want ErrOverflow"}},
		},
		{
			name: "SwapInventsAPrevious", defect: "reports an empty previous value for a key that was not there",
			groups: []string{"Swap"},
			build:  storeOf(func(b broken) swapInventsAPrevious { return swapInventsAPrevious{b} }),
			fails:  []failure{{"Swap", "swapping an absent key reported a previous value"}},
		},
		{
			name: "GetManySorted", defect: "answers a batch in key order rather than in the order asked",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManySorted { return getManySorted{b} }),
			fails: []failure{
				{"Batch/GetManyAlignsWithItsInput", `result 1 is for "a", want "missing"`},
				{"Batch/GetManyAlignsWithItsInput", "a missing key was reported as found"},
			},
		},
		{
			name: "GetManyWithoutValues", defect: "answers a batch with no values",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyNoValues { return getManyNoValues{b} }),
			fails:  []failure{{"Batch/GetManyAlignsWithItsInput", "result 0: {Key:a Value:[] Found:true"}},
		},
		{
			name: "GetManyAnswersADuplicateOnce", defect: "answers a key asked for twice in one batch only once",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyAnswersOnce { return getManyAnswersOnce{b} }),
			fails:  []failure{{"Batch/GetManyAlignsWithItsInput", "a duplicated key was dropped"}},
		},
		{
			name: "GetManyIgnoresTheBuffer", defect: "answers a batch into a slice of its own",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) getManyOwnBuffer { return getManyOwnBuffer{b} }),
			fails:  []failure{{"Batch/GetManyAppendsToTheProvidedBuffer", "the provided buffer was not used"}},
		},
		{
			name: "SetManyDropsTheLast", defect: "writes every item of a batch of two or more but the last",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) setManyDropsTheLast { return setManyDropsTheLast{b} }),
			fails:  []failure{{"Batch/SetManyAndDeleteMany", `"b": "" found=false`}},
		},
		{
			name: "DeleteManyDoesNothing", defect: "reports a batch delete it did not make",
			groups: []string{"Batch"},
			build:  storeOf(func(b broken) deleteManyDoesNothing { return deleteManyDoesNothing{b} }),
			fails:  []failure{{"Batch/SetManyAndDeleteMany", `"a" survived DeleteMany`}},
		},
		{
			name: "AtomicDeleteDoesNothing", defect: "reports an indivisible batch delete it did not make",
			groups: []string{"AtomicBatch"},
			build:  storeOf(func(b broken) atomicDeleteDoesNothing { return atomicDeleteDoesNothing{b} }),
			fails:  []failure{{"AtomicBatch", `"a" survived`}},
		},
		{
			name: "AtomicBatchSkipsTheInvalid", defect: "writes the valid part of an indivisible batch and reports success",
			groups: []string{"AtomicBatch"},
			build:  storeOf(func(b broken) atomicSkipsTheInvalid { return atomicSkipsTheInvalid{b} }),
			fails:  []failure{{"AtomicBatch", "a batch containing an invalid item was accepted"}},
		},
		{
			name: "ScanWithoutValues", defect: "yields no values through Scan and its iterator",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) scanWithoutValues { return scanWithoutValues{b} }),
			fails: []failure{
				{"Scan/PrefixAndLimit", `entry "a:1" carried value ""`},
				{"Scan/RangeBounds", "the range through Scan carried a value other than the one written for 3 keys"},
				{"Scan/RangeBounds", "the limited range through NewIterator carried a value other than the one written for 2 keys"},
			},
		},
		{
			name: "KeysYieldNothing", defect: "answers every walk through Keys with nothing",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) keysYieldNothing { return keysYieldNothing{b} }),
			fails: []failure{
				{"Scan/KeysDoesNotRequireValues", "Keys yielded nothing over a populated store"},
				{"Scan/RangeBounds", "the range through Keys yielded 0 keys, want the range's 3 in order"},
			},
		},
		{
			name: "KeysReversed", defect: "walks backwards through Keys and publishes a bytewise order",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) keysReversed { return keysReversed{b} }),
			fails: []failure{
				{"Scan/Ordered", "the store declares ordered scans but returned [b:2 b:1 a:3 a:2 a:1]"},
				{"Scan/RangeBounds", "the range through Keys yielded 3 keys, want the range's 3 in order; they differ from position 0"},
			},
		},
		{
			name: "IteratorYieldsNothing", defect: "creates iterators that end at once",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) iteratorYieldsNothing { return iteratorYieldsNothing{b} }),
			fails: []failure{
				{"Scan/Iterator", "the iterator yielded nothing over a populated store"},
				{"Scan/RefusesAWalkItDoesNotOffer", "NewIterator created an iterator for a resumed walk"},
			},
		},
		{
			name: "IteratorCloseFails", defect: "creates iterators whose Close fails",
			groups: []string{"Scan"},
			build:  storeOf(func(b broken) iteratorCloseFails { return iteratorCloseFails{b} }),
			fails:  []failure{{"Scan/Iterator", "Close after a completed iteration returned teeth: the cursor could not be released"}},
		},
		{
			name: "ScanIsLive", defect: "reads each entry of an enumeration when it yields it and says it reads at one point in time",
			groups: []string{"ScanAtARevision"},
			build:  storeOf(func(b broken) scanIsLive { return scanIsLive{b} }),
			fails: []failure{
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", `the enumeration yielded "k09" with the value "after"`},
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "the enumeration yielded a key created after it began"},
				{"ScanAtARevision/AnEnumerationDoesNotSeeALaterWrite", "the enumeration yielded 11 entries, want the 10"},
			},
		},
		{
			name: "LenCountsNothing", defect: "claims an exact count and counts nothing",
			groups: []string{"Size"},
			build:  storeOf(func(b broken) lenCountsNothing { return lenCountsNothing{b} }),
			fails:  []failure{{"Size", "Len went from 0 to 0 after three writes, and claims to be exact"}},
		},
		{
			name: "BytesFails", defect: "fails to count its bytes",
			groups: []string{"Size"},
			build:  storeOf(func(b broken) bytesFails { return bytesFails{b} }),
			fails:  []failure{{"Size", "Bytes returned " + read}},
		},
		{
			name: "ClearCloses", defect: "clears itself by closing",
			groups: []string{"Clear"},
			build:  storeOf(func(b broken) clearCloses { return clearCloses{b} }),
			fails:  []failure{{"Clear", "writing after Clear returned iqkvs: kvtest: set: closed"}},
		},
		{
			name: "ViewCallsBackOnAMiss", defect: "calls a view's callback for a key that is not there",
			groups: []string{"View"},
			build:  storeOf(func(b broken) viewCallsBackOnAMiss { return viewCallsBackOnAMiss{b} }),
			fails:  []failure{{"View", "View on an absent key: found=false called=true"}},
		},
		{
			name: "ViewSeesNothing", defect: "calls a view's callback with no bytes",
			groups: []string{"View"},
			build:  storeOf(func(b broken) viewSeesNothing { return viewSeesNothing{b} }),
			fails:  []failure{{"View", `View saw "" found=true`}},
		},
		{
			name: "TxnAppliesAsItGoes", defect: "makes each write of a transaction as it is asked for",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnAppliesAsItGoes { return txnAppliesAsItGoes{b} }),
			fails:  []failure{{"Txn/CommitsEverythingOrNothing", "a failed transaction left a write behind"}},
		},
		{
			name: "TxnReadsTheStore", defect: "reads the store inside a transaction rather than the transaction's writes",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnReadsTheStore { return txnReadsTheStore{b} }),
			fails: []failure{
				{"Txn/ReadsItsOwnWrites", `a transaction could not read its own write: "" found=false`},
				{"Txn/DeleteWithin", "the key was still visible after being deleted in the transaction"},
			},
		},
		{
			name: "TxnDropsDeletes", defect: "ignores a delete made inside a transaction",
			groups: []string{"Txn"},
			build:  storeOf(func(b broken) txnDropsDeletes { return txnDropsDeletes{b} }),
			fails:  []failure{{"Txn/DeleteWithin", "the deletion was not committed"}},
		},
		{
			name: "ImageWritesNothing", defect: "reports an image saved and writes nothing",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageWritesNothing { return imageWritesNothing{b} }),
			fails:  []failure{{"Image", "SaveImage wrote nothing"}},
		},
		{
			name: "ImageNotLoaded", defect: "reports every image loaded and loads none",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageNotLoaded { return imageNotLoaded{b} }),
			fails: []failure{
				{"Image", `"a" came back as "" found=false`},
				{"Image/CorruptImageLeavesTheStoreAlone", "a corrupt image was accepted"},
			},
		},
		{
			name: "ImageClearsFirst", defect: "clears itself before reading an image it may refuse",
			groups: []string{"Image"},
			build:  storeOf(func(b broken) imageClearsFirst { return imageClearsFirst{b} }),
			fails:  []failure{{"Image/CorruptImageLeavesTheStoreAlone", `a failed load changed the store: "" found=false`}},
		},
		{
			name: "PrefixAsAString", defect: "matches a prefix without its separator",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) prefixAsAString { return prefixAsAString{b} }),
			fails: []failure{
				{"PrefixDelete", `after deleting the prefix "p/", "pp" present = false, want true`},
				{"PrefixLen", `LenPrefix("p/") = 3, and two keys have it`},
			},
		},
		{
			name: "PrefixOfNothingFails", defect: "reports a prefix no key has as an error",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) prefixOfNothingFails { return prefixOfNothingFails{b} }),
			fails: []failure{
				{"PrefixDelete", "deleting a prefix no key has: iqkvs: key not found"},
				{"PrefixLen", "counting a prefix no key has: iqkvs: key not found"},
			},
		},
		{
			name: "DeletePrefixFails", defect: "refuses every prefix delete",
			groups: []string{"PrefixDelete", "PrefixLen"},
			build:  storeOf(func(b broken) deletePrefixFails { return deletePrefixFails{b} }),
			fails:  sayAll(write, "PrefixDelete", "PrefixLen"),
		},
		{
			name: "FlushFails", defect: "refuses every flush",
			groups: []string{"Flush"},
			build:  storeOf(func(b broken) flushFails { return flushFails{b} }),
			fails:  []failure{{"Flush", write}},
		},
		{
			name: "FlushCloses", defect: "flushes by closing",
			groups: []string{"Flush"},
			build:  storeOf(func(b broken) flushCloses { return flushCloses{b} }),
			fails: []failure{
				{"Flush", "writing after Flush returned iqkvs: kvtest: set: closed"},
				{"Flush", "a second Flush returned iqkvs: kvtest: flush: closed"},
			},
		},
		{
			name: "IndivisibleBatchOverTheLimit", defect: "publishes a batch limit and carries out an indivisible batch over it whole",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimit { return batchLimit{b} }),
			fails:  []failure{{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: <nil>"}},
		},
		{
			name: "BatchLimitNotKept", defect: "carries out part of a SetMany or a GetMany over its published limit, reporting success, and all of an indivisible batch over it",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimitNotKept { return batchLimitNotKept{batchLimit{b}} }),
			fails: []failure{
				{"BatchLimit", `a batch of 9 over a published limit of 8 was accepted and "limit-8" is not there`},
				{"BatchLimit", "a read of 9 keys over a published limit of 8 returned 8 results, so part of the batch was dropped"},
				{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: <nil>"},
			},
		},
		{
			name: "BatchLimitWrongError", defect: "refuses a SetMany at its published limit, and a SetMany, a GetMany or an AtomicSetMany over it, with an error of its own",
			groups: []string{"BatchLimit"},
			build:  storeOf(func(b broken) batchLimitWrongError { return batchLimitWrongError{batchLimit{b}} }),
			fails: []failure{
				{"BatchLimit", "a batch of exactly the published limit of 8 was refused: " + write},
				{"BatchLimit", "a batch over the published limit of 8 failed with something other than a refusal: " + write},
				{"BatchLimit", "a read over the published limit of 8 failed with something other than a refusal: " + read},
				{"BatchLimit", "an indivisible batch of 9 over a published limit of 8: " + write},
			},
		},
		{
			name: "WatchFails", defect: "ends every subscription with an error before it delivers anything",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchFails { return watchFails{b} }),
			fails: sayAll("the subscription failed before it delivered anything: "+errWatchRefused.Error(),
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/DeliversDeletions",
				"Watch/PrefixFilter"),
		},
		{
			name: "WatchFailsAtTheFirstChange", defect: "ends a subscription with an error at its first real change",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchFailsAtTheFirstChange { return watchFailsAtTheFirstChange{b} }),
			fails: append(sayAll("the subscription failed before an event arrived: "+errWatchRefused.Error(),
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/PrefixFilter"),
				failure{"Watch/DeliversDeletions", "the subscription failed before a deletion arrived: " + errWatchRefused.Error()},
			),
		},
		{
			name: "WatchEndsAtTheFirstChange", defect: "ends a subscription without an error at its first real change",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchEndsAtTheFirstChange { return watchEndsAtTheFirstChange{b} }),
			fails: append(sayAll("the subscription ended before an event arrived",
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent", "Watch/PrefixFilter"),
				failure{"Watch/DeliversDeletions", "the subscription ended before a deletion arrived"},
			),
		},
		{
			name: "WatchCallsEverythingADelete", defect: "announces every change as a deletion",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchCallsEverythingADelete { return watchCallsEverythingADelete{b} }),
			fails: sayAll("the first event was delete, want a put",
				"Watch/DeliversChanges", "Watch/AnEmptyValueIsPresentRatherThanAbsent"),
		},
		{
			name: "WatchIgnoresThePrefix", defect: "delivers every change whatever prefix was asked for",
			groups: []string{"Watch"},
			build:  storeOf(func(b broken) watchIgnoresThePrefix { return watchIgnoresThePrefix{b} }),
			fails:  []failure{{"Watch/PrefixFilter", `the filter let through "ignored:1"`}},
		},
		{
			name: "BoundIgnored", defect: "publishes an entry bound and admits everything",
			groups: []string{"MaxEntries"}, options: boundedBy(boundIgnored),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: append(sayAll("created an entry in a store already holding its bound of 128",
				"MaxEntries/EveryDoor/Set", "MaxEntries/EveryDoor/Create", "MaxEntries/EveryDoor/Swap",
				"MaxEntries/EveryDoor/Increment", "MaxEntries/EveryDoor/SetMany", "MaxEntries/EveryDoor/AtomicSetMany"),
				failure{"MaxEntries/Refuses", "the write past the bound returned <nil>, want ErrCapacity"},
				failure{"MaxEntries/Refuses", "the store holds 129 entries against a published bound of 128"},
				failure{"MaxEntries/Refuses", "the store holds 129 entries after being offered one more than its bound of 128"},
				failure{"MaxEntries/RacingWriters", "with writers racing each other the store settled at 4096 entries against a published bound of 128"},
			),
		},
		{
			name: "BoundOnSetOnly", defect: "keeps its entry bound on Set and nowhere else",
			groups: []string{"MaxEntries"}, options: boundedBy(boundOnSetOnly),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: sayAll("created an entry in a store already holding its bound of 128",
				"MaxEntries/EveryDoor/Create", "MaxEntries/EveryDoor/Swap", "MaxEntries/EveryDoor/Increment",
				"MaxEntries/EveryDoor/SetMany", "MaxEntries/EveryDoor/AtomicSetMany"),
		},
		{
			name: "BoundWrongError", defect: "refuses a write past its bound with an error of its own",
			groups: []string{"MaxEntries"}, options: boundedBy(boundWrongError),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "the write past the bound returned " + write + ", want ErrCapacity"},
				{"MaxEntries/EveryDoor/Set", "Set returned " + write + " past the bound, want ErrCapacity"},
			},
		},
		{
			name: "BoundOneShort", defect: "refuses a write when it holds one entry fewer than its bound",
			groups: []string{"MaxEntries"}, options: boundedBy(boundOneShort),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "filling the store to its bound of 128 failed at entry 127: iqkvs: capacity exceeded"},
				{"MaxEntries/EveryDoor/Set", "filling the store to its bound failed at entry 127: iqkvs: capacity exceeded"},
				{"MaxEntries/RacingWriters", "with writers racing each other the store was holding 127 entries and then took 0 more before refusing, want 1"},
				{"MaxEntries/RacingWriters", "with writers racing each other the store settled at 127 entries after being filled, want its bound of 128"},
			},
		},
		{
			name: "BoundByEvicting", defect: "says it does not evict and keeps its bound by evicting",
			groups: []string{"MaxEntries"}, options: boundedBy(boundByEvicting),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{
				{"MaxEntries/Refuses", "the write past the bound returned <nil>, want ErrCapacity"},
				{"MaxEntries/Refuses", "the first entry is gone, so the store discarded rather than refused"},
			},
		},
		{
			name: "OverwritesFail", defect: "refuses a Set or SetTTL to a key that is already there",
			groups: []string{"Core", "TTL", "Version", "ValueCAS"},
			build:  storeOf(func(b broken) overwritesFail { return overwritesFail{b} }),
			fails: sayAll(write, "Core/Overwrite", "TTL/PersistentWriteClearsAnExpiry",
				"TTL/ExpiryReplacesTheValueAndTheExpiry", "Version/VersionsChangeWithTheValue",
				"Version/CompareAndDelete", "ValueCAS"),
		},
		{
			name: "DeletesFail", defect: "refuses every Delete of a key that is there",
			groups: []string{"Core", "Exists"},
			build:  storeOf(func(b broken) deletesFail { return deletesFail{b} }),
			fails:  sayAll(write, "Core/DeleteIsIdempotent", "Exists"),
		},
		{
			name: "LenPrefixIsStale", defect: "counts a prefix once and gives that count from then on",
			groups: []string{"PrefixLen"},
			build: storeOf(func(b broken) lenPrefixStale {
				return lenPrefixStale{broken: b, counted: map[string]int64{}}
			}),
			fails: []failure{{"PrefixLen", "after deleting the prefix, LenPrefix = 2"}},
		},
		{
			name: "LenPrefixIsNegative", defect: "claims no exact count and answers a prefix count with -2",
			groups: []string{"PrefixLen"},
			build:  storeOf(func(b broken) lenPrefixNegative { return lenPrefixNegative{lenPrefixUnknown{b}} }),
			fails: []failure{{
				"PrefixLen",
				`LenPrefix("p/") = -2, which is neither a count nor the -1 that says the count is unknown`,
			}},
		},
		{
			name: "BoundCountsOverwrites", defect: "refuses an overwrite once it holds its bound",
			groups: []string{"MaxEntries"}, options: boundedBy(boundCountsOverwrites),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{{
				"MaxEntries/Refuses",
				"overwriting an entry the store already holds, at the bound, returned iqkvs: capacity exceeded",
			}},
		},
		{
			name: "BoundNeverFreesAPlace", defect: "never gives out a place a delete freed",
			groups: []string{"MaxEntries"}, options: boundedBy(boundNeverFreesAPlace),
			build: func(m *kvtest.Model) iqkvs.Store { return broken{m} },
			fails: []failure{{"MaxEntries/Refuses", "writing after a delete freed a place returned iqkvs: capacity exceeded"}},
		},
		{
			name: "EvictingStoreRefuses", defect: "says it may evict and keeps its bound by refusing",
			groups: []string{"MaxEntries"}, options: boundedBy(boundEvictsAndRefuses),
			build: storeOf(func(b broken) mayEvict { return mayEvict{b} }),
			fails: []failure{
				{"MaxEntries/Refuses", "a store that says it may evict refused a write with iqkvs: capacity exceeded"},
				{"MaxEntries/RacingWriters", "with writers racing each other a store that may evict refused every one of the 512 keys"},
			},
		},
	}
}
