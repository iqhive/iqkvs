module github.com/iqhive/iqkvs/dev

go 1.25.0

require github.com/iqhive/iqkvs v0.0.0

// The development module is never tagged and never published, so the rule that
// nested modules resolve the root by version does not apply to it: there is no
// consumer for whom this replacement could be wrong. It is here because the
// tools are tested against the API they generate for, and without it every
// GOWORK=off check would need a pushed tag before the tool that produces the
// tag's contents could be tested.
replace github.com/iqhive/iqkvs => ../

require (
	github.com/iqhive/iqkvs/driver/bbolt v0.0.0
	go.etcd.io/bbolt v1.4.3
)

require (
	golang.org/x/sys v0.29.0 // indirect
	golang.org/x/tools v0.12.1-0.20230815132531-74c255bcf846 // indirect
)

replace github.com/iqhive/iqkvs/driver/bbolt => ../driver/bbolt

require (
	github.com/bradfitz/gomemcache v0.0.0-20250403213759-d7e81fcaebc2
	github.com/iqhive/iqkvs/driver/memcached v0.0.0
	golang.org/x/exp v0.0.0-20230817173708-d852ddb80c63
)

replace github.com/iqhive/iqkvs/driver/memcached => ../driver/memcached
