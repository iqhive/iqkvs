---
driver: good
tier: 1
backend: an imaginary backend
backend_versions: 1.0 to 1.2
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
---

# Conformance mapping: good

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL | SET PX | native | TTL.Resolution |
| exists | Exists | EXISTS | native | Support[exists] |

| Capability | Why |
|---|---|
| txn | the backend has no transaction, and emulating one would not be isolation |
