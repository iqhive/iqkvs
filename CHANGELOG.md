# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Each
module in this repository is versioned and tagged independently; entries name
the module when the change is not in the root.

## [0.8.3] - 2026-10-20
### Added

- Complete benchmark registries, coverage accounting and dependency policy
  reporting after the client updates in 0.8.2.

### Notes

- This internal maintenance milestone prepares changes for the next public
  release.

## [0.8.2] - 2026-10-10
### Security

- `driver/firestore`, `driver/bigtable`, `driver/etcd`, `drivers/standard`,
  `cmd/iqkvsctl` and `examples`: `golang.org/x/net` v0.59.0, the update the
  release gate asked for after it refused v0.8.0 for the pin it carried.

## [0.8.0] - 2026-10-10
### Added

- Add Pebble and SQLite, further service adapters, DynamoDB and Bigtable,
  and an experimental Firestore driver with explicit conformance boundaries.
- Add the CLI, driver examples, migration checks, ownership audits and
  concurrent-history and wrapper-composition checks.
- Add coordinated fuzz campaigns and API, documentation and driver reviews.

### Changed

- Adopt Go 1.27 and updated codec and client behavior.

### Notes

- The root tag is `v0.8.0`; nested module tags use this version too.
  All tags are lightweight.

## [0.7.0] - 2026-03-25
### Added

- Extend memory engines with managed writers, layout controls and measured
  alternatives; add fault, ownership and composition checks.
- Add retry, circuit-breaker, loader, failover, mirror, shard and tiered
  middleware, plus shared SQL execution and PostgreSQL and MySQL adapters.
- Add memcached, bbolt, Redis and etcd adapters and their conformance suites.
- Add compression and binary codecs, observability and benchmark campaigns.

### Changed

- Adopt Go 1.26 after the intervening Go toolchain upgrades.
- Keep performance defaults provisional and distinguish partition-scoped
  atomicity from global multi-key atomicity.

### Notes

- Repository foundations and portable core
  contracts were established in 2023 and are not new in this release.

## [0.6.0] - 2024-02-01
### Added

- Add durable file storage, DSN parsing and generated driver grammars.
- Expose memory engine alternatives, bounded eviction, batched reads and
  saved images; add portable-key validation and optional-interface wrappers.
- Extend codecs and record API, escape and toolchain checks.

## [0.5.0] - 2023-09-04
### Added

- Establish the dependency-free root module, portable storage contracts,
  clocks, hashing helpers and primitive and JSON codecs.
- Introduce baseline ReadMostly and Balanced stores, ownership contracts,
  the reference model and executable conformance checks.
- Add typed and scoped wrappers with explicit capability metadata.
