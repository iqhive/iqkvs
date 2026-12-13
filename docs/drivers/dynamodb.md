# The DynamoDB driver

`driver/dynamodb` keeps values in a DynamoDB table in a documented schema. It is
Tier 2.

```go
import "github.com/aws/aws-sdk-go-v2/aws"

// awsConfig is the SDK configuration the program already has, usually from
// the SDK's LoadDefaultConfig, and it carries the credentials.
var awsConfig aws.Config

store, err := dynamodb.Open(ctx, dynamodb.Config{Table: "sessions", AWS: &awsConfig, ConsistentRead: true})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or `dynamodb://eu-west-1/sessions?consistent=true`, with credentials from an
SDK configuration rather than the string.

## Transport security

The service endpoint is HTTPS unless `Config.Endpoint`, or the SDK
configuration's `BaseEndpoint`, which `LoadDefaultConfig` fills from
`AWS_ENDPOINT_URL`, says otherwise. An `http://` endpoint is for DynamoDB Local:
it is accepted on `localhost`, `127.0.0.1` or `::1` and refused on any other
host, because a request is signed rather than encrypted, so every key, value and
session token would cross the network in cleartext and a signed request can be
replayed. `Config.InsecurePlaintext` accepts it anyway; it is a field of Go
source, no connection string can set it, and the startup log record says
`insecure_plaintext=true` while it is in use. The configuration and the store
print a credentials provider as its type, never as the keys it holds.

## The schema

A table whose key is one string partition key, `pk`. Every item the driver
writes carries the value in `v`, the key's write counter in `ver`, a random
number identifying this life of the key in `life`, and the expiry, in unix
seconds, in `exp`, which is the attribute the table's time to live should name.
`Open` checks the key schema and refuses a table in another one; it creates
nothing.

## Conditions

`Create`, `Replace`, both compare-and-swaps, `Swap` and `Touch` are one
conditional `UpdateItem` each, so DynamoDB makes every comparison.
`AtomicSetMany` is `TransactWriteItems`, up to a hundred items. `SetMany` is
`BatchWriteItem`, twenty-five items a request, and an item DynamoDB leaves
unprocessed is reported at its position rather than retried.

## Retries

Every write is sent once, whatever retries the SDK configuration or a lent
client asks for. A write that was applied and whose reply was lost leaves nobody
able to say so, and the SDK's own retry makes that worse: a `Create` that
succeeded fails its own condition the second time and reports that somebody else
holds the key, `Increment` counts twice, and `Delete` takes a key another client
has created since. The error says when a write is in doubt, through
`iqkvs.IsAmbiguous`, and sending it again is your decision. A throttled write
comes back to you too, as `KindCapacity`, where the SDK would have waited and
tried again; it was not applied, so it is safe to repeat.

Reads keep the retries you configured, or the SDK's default of three attempts.

## Expiry

DynamoDB deletes an expired item when it gets to it, which can take days. The
driver judges expiry itself, on every read, in every condition and in every
scan's filter, so a lapsed item is absent however long it stays in the table.

## Consistency

Reads are eventually consistent unless `ConsistentRead` is set, and the
descriptor says which.

## What it does not do

A scan reads the whole table whatever its prefix, and has no order. No watch
(that is DynamoDB Streams), no `Len` or `Clear`, no empty key, and a key must be
valid UTF-8.

## The escape hatch

`Store.Client` returns the SDK's `*dynamodb.Client`. A client the store built
keeps the credentials provider of `Config.AWS` behind two pointers of the
store's own, so printing the client, under any verb, through `log/slog` or as
JSON, shows an address where the keys would be. The provider still signs every
request; the `Credentials` in a copy of the client's options is that wrapper
rather than the provider `Config.AWS` holds.

A client you lend in `Config.Client` is returned as you lent it, and prints
what it was built with. Built from the SDK's static provider, it prints the
secret access key and the session token under every verb; with that provider
inside the SDK's credentials cache, as `LoadDefaultConfig` builds one, under
every verb that does not suit a pointer, `%s` and `%q` among them. Nothing in
this repository can change a client it did not build: print the store or its
`Config`, which render a provider as its type, rather than a lent client.

## A production configuration

The package's `Example`, in
[`driver/dynamodb/example_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/dynamodb/example_test.go), is the
configuration the driver report's ninth item asks a driver to publish. It names
no `Endpoint`, so the store talks to the regional HTTPS endpoint with the
certificate verified; `Endpoint` is for DynamoDB Local. The keys come from the
environment rather than from source. The SDK's retries are left at their
default, because the store applies them to reads alone. The configuration has no
timeout of its own, so `Open` is given a context with a deadline and
`iqkvs.WithTimeout` bounds every operation after it, a read's retries included.
`ConsistentRead` is set, and a strict `iqkvs.Require` asks for the linearizable
reads it gives. Its enumeration carries a limit, which matters more here than
anywhere: a scan reads the table from the start whatever its prefix.

`go test` compiles it and does not run it, because running it needs a table.
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it.

## Where the detail is

[`driver/dynamodb/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/dynamodb/MAPPING.md).
Its conformance suite runs under `IQKVS_IT` against DynamoDB Local.
