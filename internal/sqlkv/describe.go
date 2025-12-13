package sqlkv

import "github.com/iqhive/iqkvs"

// Describe adds to a driver's descriptor what the core offers over the
// engine's statements: each capability whose statements the engine supplies,
// at the level the core performs it, and the fields those capabilities rest
// on. View is added only over an executor that lends its buffers. Watch,
// which the core does not perform, is never added, which is how a descriptor
// publishes it as unsupported; Txn, AtomicBatch and ConsistentScan are added
// only where the engine's strategies and the module's configuration allow
// them.
func (s *Store) Describe(d *iqkvs.Descriptor) {
	if d.Support == nil {
		d.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
	add := func(level iqkvs.SupportLevel, caps ...iqkvs.Capability) {
		for _, c := range caps {
			d.Capabilities |= c
			d.Support[c] = level
		}
	}
	if s.Has(StmtSetTTL, StmtExpiration, StmtTouch, StmtPersist) {
		// Expiry is enforced by every read's predicate rather than by the
		// engine: the deadline is judged by one clock and a lapsed row is
		// invisible to every read, scan and count until a write reclaims it.
		add(iqkvs.EmulatedStrong, iqkvs.CapTTL)
		d.Expiration = iqkvs.LogicallyEnforced
		d.TTL = iqkvs.TTLDescriptor{Min: TTLResolution, Resolution: TTLResolution}
		d.Notes = append(d.Notes, s.sweepNote())
	}
	if s.Has(StmtExists) {
		add(iqkvs.Native, iqkvs.CapExists)
	}
	if s.Has(StmtReplace) && (s.Has(StmtCreate) || s.Has(StmtInsert, StmtDeleteLapsed, StmtExists)) {
		add(iqkvs.Native, iqkvs.CapConditional)
	}
	if s.Has(StmtGetVersioned, StmtCompareAndSwap, StmtCompareAndDelete, StmtRevision) {
		// Revision, the write counter, rides on the version bit.
		add(iqkvs.Native, iqkvs.CapVersion)
	}
	switch {
	case !s.canSwap():
	case s.spec.Versions.Swap == SwapReturningOld:
		add(iqkvs.Native, iqkvs.CapSwap)
	default:
		// A locked read and a write in one transaction, or a locked
		// rewrite with an insert arm that a lost race runs again.
		add(iqkvs.EmulatedStrong, iqkvs.CapSwap)
	}
	if s.Has(StmtCompareAndSwapValue) {
		add(iqkvs.Native, iqkvs.CapValueCAS)
	}
	if s.Has(StmtRowForUpdate, StmtRowRewrite, StmtInsert) {
		// Composed: the row is read, the sum taken in Go and the row
		// written, inside one transaction that holds the row. Guarded: one
		// statement, with the composed path only to report a value the
		// guard refused, which it leaves unchanged.
		level := iqkvs.EmulatedStrong
		if s.spec.Versions.Counter == CounterGuarded && (s.Has(StmtIncrementReturning) || s.Has(StmtIncrementInsertID)) {
			level = iqkvs.Native
		}
		add(level, iqkvs.CapCounter)
		d.CounterEncoding = iqkvs.DecimalASCII
	}
	if s.Has(StmtScanFwd, StmtScanFwdOpen, StmtScanRev, StmtScanRevOpen,
		StmtKeysFwd, StmtKeysFwdOpen, StmtKeysRev, StmtKeysRevOpen) {
		add(iqkvs.Native, iqkvs.CapScan, iqkvs.CapOrderedScan)
		d.Ordering = iqkvs.Bytewise
		d.Scan = iqkvs.ScanDescriptor{Ordered: true, ServerSide: true}
	}
	// A batch always runs: as row-group statements, a pipeline or point
	// statements in one transaction.
	add(iqkvs.Native, iqkvs.CapBatch)
	if s.TxnReady() {
		// The engine's own transaction, at the isolation its strategies
		// give (spec_txn.go).
		add(iqkvs.Native, iqkvs.CapTxn)
		d.TxnIsolation = s.spec.Txn.Isolation
	}
	if s.AtomicReady() {
		// One engine transaction, never split, refused before any input or
		// output beyond the batch limits, which are therefore published.
		add(iqkvs.Native, iqkvs.CapAtomicBatch)
		d.Atomicity = iqkvs.MultiKey
		d.Limits.MaxBatchOps = s.tuning.MaxBatchOps
		d.Limits.MaxBatchBytes = int(s.tuning.MaxBatchBytes)
	}
	if d.Capabilities.Has(iqkvs.CapScan) && s.ConsistentScanReady() {
		// One snapshot transaction held across a walk that asks for it;
		// every other walk pages at the present.
		add(iqkvs.Native, iqkvs.CapConsistentScan)
		d.Scan.Snapshot = true
	}
	if s.Has(StmtLen) {
		add(iqkvs.Native, iqkvs.CapLen, iqkvs.CapExactLen, iqkvs.CapBytes, iqkvs.CapExactBytes)
	}
	if s.exec.Traits().LendsBuffers {
		// View borrows the client's own buffer for the callback's length.
		add(iqkvs.Native, iqkvs.CapView)
	}
	// Clear and DeletePrefix are one statement each, indivisible against
	// readers everywhere. Against writers they are linearizable where the
	// engine serialises every writer, SQLite's one writer, and not where it
	// runs them at READ COMMITTED, as PostgreSQL does and MySQL's Open
	// sessions do: a key inserted into the range after the statement began
	// survives it while a key updated after it began is deleted, so a
	// writer's earlier write can outlive the delete and its later one not
	// (the concurrent deletion case in shared-suite item 21).
	rangeLevel := iqkvs.Native
	if s.spec.Write != WriteImmediate && (s.Has(StmtClear) || s.Has(StmtDeleteRange, StmtDeleteFrom)) {
		rangeLevel = iqkvs.EmulatedWeak
		d.Notes = append(d.Notes, "Clear and DeletePrefix are each one DELETE, indivisible against readers; at READ COMMITTED, "+
			"PostgreSQL's default and the isolation MySQL's Open sessions run, they are not linearizable against concurrent writers, "+
			"since a key inserted into the range after the statement began survives it while a key updated after it began is deleted")
	}
	if s.Has(StmtClear) {
		add(rangeLevel, iqkvs.CapClear)
	}
	if s.Has(StmtDeleteRange, StmtDeleteFrom) {
		add(rangeLevel, iqkvs.CapPrefixDelete)
	}
	if s.Has(StmtLenRange, StmtLenFrom) {
		add(iqkvs.Native, iqkvs.CapPrefixLen)
	}
}
