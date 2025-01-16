package sqlkv

// DurabilitySpec is the durability group's strategies.
type DurabilitySpec struct {
	// Flush is how Flush waits for earlier writes.
	Flush FlushStrategy
}

// FlushStrategy is how Flush is performed.
type FlushStrategy uint8

// The flush strategies. The zero value withdraws Flush.
const (
	// FlushWriterBarrier acquires and releases the writer: every write
	// before it has committed, each already synced at synchronous=FULL
	// (SQLite).
	FlushWriterBarrier FlushStrategy = iota + 1
)
