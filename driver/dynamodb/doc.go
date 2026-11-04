// Package dynamodb stores values in a DynamoDB table in section 33's
// documented default schema, Beta.
//
//	store, err := dynamodb.Open(ctx, dynamodb.Config{Table: "sessions", AWS: &awsConfig, ConsistentRead: true})
//
// It is held to the driver report of the design, docs/writing-a-driver.md in
// this repository. Its conformance suite runs under IQKVS_IT against the
// pinned amazon/dynamodb-local image; what runs in every build is the
// configuration, the connection string, the descriptor and the request
// builders.
//
// # The model
//
// A table whose key is one string partition key, pk. Every item this driver
// writes carries the value in v, a binary attribute; the key's write counter
// in ver; a random number identifying this life of the key in life; and an
// expiry in exp, in unix seconds, which is the attribute the table's time to
// live should name. A version is the life and the counter together, so a
// token read before a key was deleted never matches the key created again.
// Create, Replace, both compare-and-swaps, Swap and Touch are one conditional
// UpdateItem each; Increment is a read and one conditioned on the version.
//
// # Backend version window
//
// The DynamoDB API as the aws-sdk-go-v2 dynamodb service module this
// module's go.mod requires speaks it, recorded for each release in
// compatibility.json, and DynamoDB Local at the digest the integration stack
// pins.
//
// # Unsupported capabilities
//
// No ordered, range, reverse or consistent scan: a table scan has no order and
// is a sequence of pages. No watch, which is DynamoDB Streams and another API.
// No transaction beyond the atomic batch, no Len, Clear or Flush, and no empty
// key. MAPPING.md says why for each.
//
// # Backend configuration the descriptor depends on
//
// ConsistentRead: without it reads are eventually consistent and the
// descriptor says Eventual. The table's key schema is checked at Open and a
// table whose key is not pk is refused. Whether the table's time to live names
// exp decides whether a lapsed item is ever physically removed, which the
// descriptor notes; reads treat it as absent either way. Construction creates
// nothing.
//
// # Transport security
//
// The service endpoint is https, verified by the SDK's HTTP client, unless
// Config.Endpoint or the SDK configuration's BaseEndpoint says otherwise. An
// http:// endpoint is for DynamoDB Local and is accepted on localhost,
// 127.0.0.1 or ::1; on any other host it is refused, because a request is
// signed rather than encrypted and every key, value and session token would
// cross the network in cleartext, unless Config.InsecurePlaintext is set in
// Go, which no connection string can reach. The startup log record says
// plaintext=true for a plaintext endpoint and insecure_plaintext=true when
// the permission is in use. Config.String, and every other way the
// configuration or the store is printed, renders a credentials provider as
// its type and never as the keys it holds.
//
// # The native escape hatch
//
// Client returns the *dynamodb.Client. A client the store built keeps the
// credentials provider of Config.AWS behind two pointers of the store's own, so
// printing the client, under any verb, through log/slog or as JSON, shows an
// address where the keys would be. The provider still signs every request, and
// the Credentials in a copy of the client's options is that wrapper rather than
// the provider Config.AWS holds.
//
// A client lent in Config.Client is returned as it was lent, and prints what it
// was built with. Built from the SDK's static provider, it prints the secret
// access key and the session token under every verb; with that provider inside
// the SDK's credentials cache, as config.LoadDefaultConfig builds one, under
// every verb that does not suit a pointer, %s and %q among them. Nothing in
// this repository can change a client it did not build: print the store or its
// Config, which render a provider as its type, rather than a lent client.
package dynamodb
