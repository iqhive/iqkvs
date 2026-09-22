module github.com/iqhive/iqkvs/driver/dynamodb

go 1.27.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/aws/aws-sdk-go-v2 v1.41.6
	github.com/aws/aws-sdk-go-v2/credentials v1.19.15
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.57.0
	github.com/aws/smithy-go v1.25.0
	github.com/iqhive/iqkvs v0.0.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.4.22 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.7.22 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.8 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.11.20 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
