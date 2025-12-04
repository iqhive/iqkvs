// Package rediswire defines shared Redis wire formats.
//
// Adapters over one backend must agree on stored bytes, cluster routing and
// script text. Independent copies can drift while each passes its own tests.
// Keeping client-independent definitions in the root lets adapters share them
// without importing one another's third-party clients.
//
// Envelopes carry versions, slot arithmetic keeps a grouped command on one
// node, and script digests identify the exact text sent to the server. Decimal
// counter encoding belongs to internal/driverutil so those rules have one owner.
package rediswire
