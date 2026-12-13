# The quirk register

One row per behaviour of the incumbent that the `legacy` module had to decide
about. the legacy adapter scope named four; reading the source rather than the notes found
more, which is why this is a register and not a phrase in a paragraph.

Each row names the incumbent file and line the behaviour was read from, whether
`legacy` preserves it, the `// Compat:` marker in the source that preserves it
where there is one, the test that fails if that code is removed, and the section
of [the migration guide](incumbent.md) the marker's link resolves to.

`dev/tools/cmd/compatcheck` holds the three sides together: it fails on a
`// Compat:` marker whose link does not resolve, on a marker with no row here,
and on a row that names no test.

Sources are the incumbent's own files, cited by file and line, and
`github.com/patrickmn/go-cache` v2.1.0 where the behaviour belongs to the cache
rather than to the incumbent.

## Preserved

| ID | Behaviour | Read from | Marker | Test | Guide |
|---|---|---|---|---|---|
| Q-01 | A miss is a 404 on memory and Bigtable and `(nil, nil)` on Redis | `storage_memory.go:50`, `storage_redis.go:135`, `storage_bigtable.go:164`, `storage_bigtable.go:174` | `adapt.go` `StorageLoad` | `TestQ01ThreeMissRepresentations` | [Three miss representations](incumbent.md#three-miss-representations) |
| Q-02 | `StorageExpire` on an absent key is a 404 on memory and silence on Redis | `storage_memory.go:66`, `storage_redis.go:198` | `adapt.go` `StorageExpire` | `TestQ02ExpireOnAnAbsentKey`, `TestTouchOverRedisReportsAnAbsentKey` | [Expire on an absent key](incumbent.md#expire-on-an-absent-key) |
| Q-03 | A value and its expiry are two calls, with a window between them | `storage_memory.go:35`, `storage_memory.go:60` | `adapt.go` `StorageExpire` | `TestQ03SaveAndExpireWereTwoCalls`, `TestDeferredSavesOfAKeyLandInOrder` | [Save and expire were two calls](incumbent.md#save-and-expire-were-two-calls) |
| Q-04 | The prefix scan is unbounded, and `WithScanLimit(0)` restores that | `storage_memory.go:128`, `storage_redis.go:275` | `adapt.go` `StoragePrefixScan` | `TestQ04PrefixScan` | [Prefix scan was unbounded](incumbent.md#prefix-scan-was-unbounded) |
| Q-05 | An empty prefix scan returns a nil slice | `storage_memory.go:127`, `storage_redis.go:267` | `adapt.go` `StoragePrefixScan` | `TestQ05AnEmptyScanReturnsNil` | [An empty scan returns nil](incumbent.md#an-empty-scan-returns-nil) |
| Q-08 | An ordinary value saved as decimal text is a counter | `storage_memory_test.go:66`, `storage_memory.go:107` | `adapt.go` `increment` | `TestQ08AValueAndACounterShareARepresentation`, `TestStorageIncr` | [A value and a counter share a representation](incumbent.md#a-value-and-a-counter-share-a-representation) |
| Q-14 | A location with no colon gets `:6379`, tested after the password is removed | `storage_redis.go:34` | `redisloc.go` `ParseRedisLocation` | `TestParseRedisLocation`, `FuzzRedisLocation` | [A location with no colon gets 6379](incumbent.md#a-location-with-no-colon-gets-6379) |
| Q-17 | A non-positive expiry makes the key permanent on memory and deletes it on Redis | `storage_memory.go:68` via go-cache `cache.go:57`, `storage_redis.go:198` | `adapt.go` `expireNonPositive` | `TestQ17ANonPositiveExpiry` | [A non-positive expiry](incumbent.md#a-non-positive-expiry) |
| Q-18 | Deleting a key that is not there is not an error | `storage_memory.go:89`, `storage_redis.go:217`, `storage_bigtable.go:228` | none: the store underneath already does this | `TestQ18DeletingAnAbsentKeyIsNotAnError` | [What each incumbent behaviour becomes](incumbent.md#what-each-incumbent-behaviour-becomes) |
| Q-21 | A nil store is not ready, and its methods refuse rather than panic | `storage_memory.go:28`, `storage_redis.go:57`, `storage_bigtable.go:131` | `adapt.go` `Ready` | `TestQ12ReadyIsALiveCheck` | [A nil store is not ready](incumbent.md#a-nil-store-is-not-ready) |

## Not preserved

| ID | Behaviour | Read from | Why not | Option that restores it | Test | Guide |
|---|---|---|---|---|---|---|
| Q-06 | `StorageExists` on Redis fetches the value and flattens every error into `"Database query execution 1"` | `storage_redis.go:155` | Reproducing it means deliberately destroying an error | none | `TestQ06ExistsKeepsItsError` | [Redis exists discarded its error](incumbent.md#redis-exists-discarded-its-error) |
| Q-07 | The prefix is a glob on Redis: `KEYS keyprefix+"*"` with no escaping | `storage_redis.go:275` | Globbing would change the key set for every caller who was on memory, where the prefix was literal | none; audit prefixes containing `[`, `?` or `*` | `TestQ04PrefixScan` | [Prefix scan means two things](incumbent.md#prefix-scan-means-two-things) |
| Q-09 | Counters return `int` and truncate silently where `int` is 32 bits | `storage_redis.go:236`, `storage_memory.go:112` | A silent truncation is a data defect | none | `TestQ08AValueAndACounterShareARepresentation` | [Counters narrow to int](incumbent.md#counters-narrow-to-int) |
| Q-10 | Memory's increment asserts the stored value to `[]byte` unchecked, so a value of another type panics | `storage_memory.go:107`, `storage_memory.go:145` | Unreachable through `GenericKVStore`, which can only store `[]byte`, and a panic is not a behaviour a caller can depend on | none | `TestQ08AValueAndACounterShareARepresentation` | [A value and a counter share a representation](incumbent.md#a-value-and-a-counter-share-a-representation) |
| Q-12 | `Ready()` is a boolean fixed at construction, so a backend that goes away stays ready | `storage_memory.go:27`, `storage_redis.go:56`, `storage_bigtable.go:130` | Stale health is the defect `Pinger` exists to fix | `WithReadyTTL`; a store with no `Pinger` reports ready always, which is the incumbent's answer and the right one in this process | `TestQ12ReadyIsALiveCheck` | [What each incumbent behaviour becomes](incumbent.md#what-each-incumbent-behaviour-becomes) |
| Q-13 | The password and the port are decided before `tls://` is removed, so `tls://host` dials `tls:/` without TLS, with `host` as the password, and `tls://host/pw` dials `host` with no port | `storage_redis.go:29`, `storage_redis.go:34`, `storage_redis.go:40` | Silently dropping transport security is a defect no migration should inherit | none | `TestATLSLocationAlwaysUsesTLS`, `TestParseRedisLocation`, `FuzzRedisLocation` | [A tls location always uses TLS](incumbent.md#a-tls-location-always-uses-tls) |
| Q-15 | Constructors log and return `nil` on failure | `storage_redis.go:47`, `storage_bigtable.go:33` | `Adapt` is handed a store that is already open, so the case does not arise; `Open` returns an error | `Adapt(nil)` still behaves as the incumbent did, see Q-21 | `TestQ12ReadyIsALiveCheck` | [A nil store is not ready](incumbent.md#a-nil-store-is-not-ready) |
| Q-16 | Memory stores the caller's slice and hands it back, so caller and store share memory | `storage_memory.go:39`, `storage_memory.go:56` | The ownership contract; `Import` copies in both directions so an incumbent store underneath cannot leak it through | none | `TestImportConformance` (`Ownership`), `TestSetTTLKeepsItsOwnCopyOfTheValue` | [Memory values aliased the caller's slice](incumbent.md#memory-values-aliased-the-callers-slice) |
| Q-19 | Bigtable's `StorageExists` reads the whole row and treats any 404 as absent | `storage_bigtable.go:178` | `Exists` is a real existence test here | none | `TestImportConformance` | [What each incumbent behaviour becomes](incumbent.md#what-each-incumbent-behaviour-becomes) |
| Q-20 | The prefix scan's order is whatever the backend gives: map iteration on memory, `KEYS` order on Redis | `storage_memory.go:128`, `storage_redis.go:275` | Nothing promised an order, and the incumbent's own test accepted either (`interface_test.go:85`) | none; nothing is promised here either | `TestMemory` | [Prefix scan was unbounded](incumbent.md#prefix-scan-was-unbounded) |
| Q-22 | `StorageIncr`'s comment says an empty value is zero; the code passes `""` to `strconv.Atoi` and returns a 500 | `interface.go:11`, `storage_memory.go:105` | `Import` follows the comment and treats an empty value as zero, because that is what every caller was told | none | `TestImportConformance` (`Counter`) | [What each incumbent behaviour becomes](incumbent.md#what-each-incumbent-behaviour-becomes) |
| Q-23 | A value stored as nil is accepted by `StorageSave` and then refused by `StorageLoad` with `"type assertion failed"` | `storage_memory.go:39`, `storage_memory.go:52` | A value written through `Import` has to be readable through it, so a nil slice is stored as an empty one | none | `TestImportConformance` (`NilValueIsStorable`), `TestSetTTLStoresNilAsEmpty` | [What each incumbent behaviour becomes](incumbent.md#what-each-incumbent-behaviour-becomes) |
| Q-24 | A location with no host, such as an empty one or `:6379`, becomes an address Go dials on the local machine, and `/password` is dialled as a host | `storage_redis.go:34` | An unset variable should fail where the store is opened, not reach whatever Redis listens locally | none | `TestParseRedisLocation`, `TestARefusedLocationCarriesNothingFromIt`, `FuzzRedisLocation` | [A location with no host is refused](incumbent.md#a-location-with-no-host-is-refused) |
