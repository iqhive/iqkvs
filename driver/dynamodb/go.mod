module github.com/iqhive/iqkvs/driver/dynamodb

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/aws/aws-sdk-go-v2 v1.47.0
	github.com/aws/aws-sdk-go-v2/credentials v1.20.5
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.69.0
	github.com/aws/smithy-go v1.28.2
	github.com/iqhive/iqkvs v0.0.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.3 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.19 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.3 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
