module github.com/iqhive/iqkvs/dev

go 1.21.0

require github.com/iqhive/iqkvs v0.0.0

// The development module is never tagged and never published, so the rule that
// nested modules resolve the root by version does not apply to it: there is no
// consumer for whom this replacement could be wrong. It is here because the
// tools are tested against the API they generate for, and without it every
// GOWORK=off check would need a pushed tag before the tool that produces the
// tag's contents could be tested.
replace github.com/iqhive/iqkvs => ../
