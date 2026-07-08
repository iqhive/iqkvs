package dynamodb_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzDynamoDBConfig holds the connection-string path to refusing what it
// cannot use with ErrInvalidArgument and never panicking.
func FuzzDynamoDBConfig(f *testing.F) {
	for _, seed := range []string{
		"dynamodb://eu-west-1/sessions",
		"dynamodb://us-east-1/t.b-c_d?consistent=true&casattempts=3",
		"dynamodb://local/t?endpoint=http%3A%2F%2Flocalhost%3A8000",
		"dynamodb:///x",
		"dynamodb://r/ab",
		"dynamodb://r/t?endpoint=%%",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := dynamodb.ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
		}
	})
}
