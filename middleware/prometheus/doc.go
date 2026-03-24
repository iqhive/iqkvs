// Package prometheus publishes a store's operations as Prometheus metrics.
//
// It is the telemetry contract's metric list as collectors: the operation count by driver,
// operation and result class; the duration histogram; the request and response
// bytes; the batch size; the partial failures; the retries; and the store's own
// entries, bytes, evictions and expirations.
//
// # It owns no registry and installs nothing
//
// [New] takes the registry to register on, and a caller who passes none gets a
// [Metrics] that is registered nowhere and can be handed to
// [prometheus.Registerer.Register] later. Nothing here runs at package
// initialisation, there is no package-level collector, and importing this
// package changes no global state. That is the same rule section 26 gives
// drivers, for the same reason: a program's telemetry is the program's to
// arrange.
//
// # Labels, and the four that are forbidden
//
// Every metric carries driver and operation, and the counter carries a result
// class of ok, miss, rejected or error. All three are small enumerations this
// library defines.
//
// No metric carries a key, a value, a user identifier or an error string.
// the telemetry contract forbids all four as default labels, and the last is the one that
// looks harmless: an error's text is unbounded, may carry an address or a
// credential, and would turn one counter into a new time series per distinct
// failure. A caller who wants keys recorded supplies a sanitizer through
// [WithKeySanitizer] and gets a bounded label of their own making.
//
// # The expiration backlog costs a call
//
// the telemetry contract names it, and unlike everything else on the list it is not in
// [iqkvs.Stats]: it is the store's physical entry count less the entries a
// caller can see, and the second of those is what [iqkvs.Sizer.Len] returns. On
// a remote backend that is a round trip, and a scrape that makes a round trip
// per store is a scrape that can time out because the backend is slow.
//
// So it is off by default and turned on with [WithExpirationBacklog], which
// says in its own documentation what it costs.
package prometheus

// This file is documentation only.
