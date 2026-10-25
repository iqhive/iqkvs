# Coverage

The configured groups have independent coverage floors. `go run ./dev/tools/cmd/coverage --run` measures
unit tests; `IQKVS_IT=1 go run ./dev/tools/cmd/coverage --run` includes the backend stack. Keep the raw
profile and source revision with each result.

<!-- coverage:groups -->
Not measured yet: `go run ./dev/tools/cmd/coverage --run` writes the data this section is rendered from.
<!-- /coverage -->
