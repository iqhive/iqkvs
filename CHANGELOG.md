# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Each
module in this repository is versioned and tagged independently; entries name
the module when the change is not in the root.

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
