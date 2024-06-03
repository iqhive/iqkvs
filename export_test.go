package iqkvs

// InterfaceImpliedCapabilities is the set of capabilities a method set can
// imply, exposed to this package's external tests.
//
// A test that claims a store carries every such capability is then held to
// the list [CheckDescriptorConsistency] itself compares over, rather than to a
// copy of it that could fall behind when a capability is added.
const InterfaceImpliedCapabilities = interfaceImpliedCapabilities

// MappedEventForTest applies a mapped store's translation to one event.
//
// It is exported to this package's external tests because the events that
// describe a subscription rather than a key, a lag notice or a reset, cannot be
// asked for: a store emits one when it has lost something, which a test cannot
// arrange on demand over every store. The translation is the part with a rule
// in it, so it is the part driven directly.
func MappedEventForTest(m *MappedStore, e Event, callerPrefix string) (Event, bool) {
	return m.translateEvent(e, callerPrefix)
}
