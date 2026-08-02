---
driver: skeleton
tier: community
backend: a Go map in this process, standing in for the backend a real driver talks to
backend_versions: none, because the map has no versions; a real driver names the versions its integration tests pin
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../../SECURITY.md
probed: true
---

# Conformance mapping: examples/driver-skeleton

What each portable operation becomes in the backend, how well the backend does
it, and what this driver refuses. `kvtest.CheckMapping` opens a running store
and holds every row to it: a capability the store advertises and this document
does not list fails, a row whose support level differs from the store's fails,
and a refusal of something the store advertises fails.

A real driver's native column names the backend's commands. This one names map
operations, which is the point: the table is filled in the same way whatever
is underneath.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| exists | Exists | a map lookup that copies nothing | native | Support[exists] |
| empty_key | every keyed operation | a map accepts the empty string as a key | native | Support[empty_key] |
| binary_key | every keyed operation | a map accepts any string as a key | native | Support[binary_key] |

Get, Set and Delete are the core every store has, and are not rows: a map
index, a copy into the map, and delete.

## What this driver refuses, and why

| Capability | Why |
|---|---|
| ttl | nothing expires in the map; a driver adds expiry when its backend has it, or keeps a deadline beside each value and checks it on read |
| batch | the core operations are enough for a skeleton; a backend with pipelining or multi-key commands is where batches earn a row |
| scan | enumeration needs a cursor contract a skeleton would only get wrong by being short |
| watch | there is no change feed |
| persistent | the map is gone when the process is |
