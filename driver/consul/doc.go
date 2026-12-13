// Package consul stores values in a Consul agent's key-value store, under a
// prefix, Beta.
//
//	store, err := consul.Open(ctx, consul.Config{Address: "127.0.0.1:8500", Prefix: "app/cache", Consistent: true})
//
// It is held to the driver report of the design, docs/writing-a-driver.md in
// this repository. Its conformance suite runs under IQKVS_IT against the
// hashicorp/consul image the integration stack pins; what runs in every build
// is the configuration, the connection string and the key rules.
//
// # The model
//
// A key is a path under the store's prefix. Its version is its modify index,
// which the agent raises on every write to it. Create is a check-and-set at
// index zero, compare-and-swap is one at the version's index, both in a
// transaction that reads the key back so the new version is returned, and
// compare-and-delete is an index check and a delete in one transaction.
// Batches are KV transactions of up to sixty-four operations; the atomic ones
// are one transaction each.
//
// # Backend version window
//
// Consul agents serving the v1 HTTP API with KV transactions, 1.10 and
// later. The client library is the github.com/hashicorp/consul/api version
// this module's go.mod requires, recorded for each release in
// compatibility.json.
//
// # Unsupported capabilities
//
// No expiry: a session's TTL releases locks and is not a store expiry. No
// exists check that does not read the value, no transaction with reads that
// later writes depend on, no Flush, no image. A watch is best-effort and does
// not resume. Keys are UTF-8 paths with no empty, '.' or '..' segment, because
// a key travels in a URL path, and anything else is refused before a request.
// MAPPING.md says why for each.
//
// # Backend configuration the descriptor depends on
//
// Consistent: without it reads use the agent's default mode and the
// descriptor says Eventual. A store with no prefix has the agent's whole
// key-value store as its scope, and Clear is not offered. Access control is
// the token's, which the descriptor cannot see: a token that may read and not
// write makes every write fail at the agent.
//
// # Transport security and the environment
//
// Config.HTTPS, or Config.TLS.Enabled, dials the agent over TLS with its
// certificate verified, against the host's authorities or the private one
// Config.TLS names; TLS.InsecureSkipVerify is the one way to turn verification
// off. Without either the agent is reached over plain HTTP, which Open accepts
// for an agent on this machine, at localhost, 127.0.0.1 or ::1 or on a unix
// socket, and refuses for any other, because the ACL token travels in a header
// and every key and value in the request, unless Config.InsecurePlaintext is
// set in Go. The startup log record says insecure_plaintext=true when it is in
// use.
//
// An Address of unix:// and a socket's name reaches an agent on a unix socket:
// a path, or on Linux an @ and a name in the abstract namespace. The client
// library's constructor reads such an address itself and builds a client of its
// own for it, in place of the one it is handed, which would take every request
// past this driver's transport. So the store hands the library the socket's
// name rather than the address, and dials the socket itself, through no proxy,
// and everything below about what a request carries holds for a socket as it
// does for a port.
//
// A store that builds its own client builds it from its Config alone, which is
// section 2's rule that a constructor reads no environment variable. The
// client library's constructor still consults its own default configuration,
// and what it could take from there, a token and an Enterprise namespace and
// partition, is removed from every request before it is sent. Config.
// ReadEnvironment is the opt-in to the consul command's environment:
// CONSUL_HTTP_TOKEN_FILE and CONSUL_HTTP_TOKEN supply the ACL token when
// Config.Token is empty; CONSUL_HTTP_AUTH adds HTTP basic authentication to
// every request; CONSUL_HTTP_SSL=true turns TLS on, and satisfies the
// plain-HTTP rule as HTTPS does; CONSUL_CACERT, CONSUL_CAPATH,
// CONSUL_CLIENT_CERT, CONSUL_CLIENT_KEY and CONSUL_TLS_SERVER_NAME configure
// it when Config.TLS names no material; and CONSUL_NAMESPACE and
// CONSUL_PARTITION select the namespace and partition the keys are in.
// CONSUL_HTTP_ADDR is replaced by Config.Address and CONSUL_HTTP_SSL_VERIFY=
// false does not turn verification off, with or without the opt-in. The
// startup log record says read_environment, where the token came from and
// whether basic authentication came from the environment, and carries neither.
//
// # The native escape hatch
//
// Client returns the *api.Client. It keeps the configuration it was built
// from, the ACL token included, in a field package fmt prints, and nothing in
// this repository can change a type it does not declare: print the store or its
// Config, which render the token as a marker under every verb, as JSON and
// through log/slog, rather than the client.
package consul
