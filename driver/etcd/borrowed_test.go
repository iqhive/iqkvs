package etcd

import (
	"errors"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestEveryTransportSecurityFieldIsRefusedOverABorrowedClient closes the gap a
// hand-written list of field names left.
//
// New is documented as refusing by name every field that describes how to dial,
// and the list it refused collapsed the whole transport security struct into its
// Enabled field. Six sub-fields under it were accepted and then ignored, so an
// operator who named a private certificate authority on a borrowed client
// believed a private authority was in force and nothing read the field. Each of
// them is a row here, and the refusal has to name the sub-field rather than the
// struct, because an operator reading it has to know which of their settings was
// the one being thrown away.
func TestEveryTransportSecurityFieldIsRefusedOverABorrowedClient(t *testing.T) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{shared.Endpoint()},
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
	})
	if err != nil {
		t.Fatalf("building a client to lend: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	for _, row := range []struct {
		name  string
		tls   driverutil.TLS
		field string
	}{
		{"Enabled", driverutil.TLS{Enabled: true}, "TLS.Enabled"},
		{"ServerName", driverutil.TLS{ServerName: "etcd.example"}, "TLS.ServerName"},
		{"RootCAFile", driverutil.TLS{RootCAFile: "/etc/pki/private-ca.pem"}, "TLS.RootCAFile"},
		{"RootCAPEM", driverutil.TLS{RootCAPEM: []byte("-----BEGIN CERTIFICATE-----")}, "TLS.RootCAPEM"},
		{"ClientCertFile", driverutil.TLS{ClientCertFile: "/etc/pki/client.pem"}, "TLS.ClientCertFile"},
		{"ClientKeyFile", driverutil.TLS{ClientKeyFile: "/etc/pki/client.key"}, "TLS.ClientKeyFile"},
		{"ClientCertPEM", driverutil.TLS{ClientCertPEM: []byte("-----BEGIN CERTIFICATE-----")}, "TLS.ClientCertPEM"},
		{"ClientKeyPEM", driverutil.TLS{ClientKeyPEM: []byte("-----BEGIN EC PRIVATE KEY-----")}, "TLS.ClientKeyPEM"},
		{"MinVersion", driverutil.TLS{MinVersion: 0x0304}, "TLS.MinVersion"},
		{"InsecureSkipVerify", driverutil.TLS{InsecureSkipVerify: true}, "TLS.InsecureSkipVerify"},
	} {
		t.Run(row.name, func(t *testing.T) {
			store, err := New(t.Context(), client, Config{Name: "borrowed", Prefix: uniquePrefix(), TLS: row.tls})
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatalf("a borrowed store accepted %s, which nothing reads; an operator setting it believes a transport they do not have", row.field)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the refusal is not a structured invalid-argument error: %v", err)
			}
			if !strings.Contains(err.Error(), row.field) {
				t.Errorf("the refusal does not name %s, so an operator cannot tell which setting was ignored: %v", row.field, err)
			}
		})
	}
}

// TestABorrowedStoreStillReadsWhatItIsDocumentedToRead is the other half.
//
// A refusal that refused everything would pass the table above and leave New
// unusable, so the fields the store really does read are named here. They are
// the list borrowedFields returns, exercised through the constructor rather than
// asserted against itself.
func TestABorrowedStoreStillReadsWhatItIsDocumentedToRead(t *testing.T) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{shared.Endpoint()},
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
	})
	if err != nil {
		t.Fatalf("building a client to lend: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	probe := false
	store, err := New(t.Context(), client, Config{
		Name:              "borrowed",
		Prefix:            uniquePrefix(),
		HealthTimeout:     10 * time.Second,
		ProbeServer:       &probe,
		AllowFlush:        true,
		ScanBatchSize:     64,
		MaxKeysPerRequest: 32,
	})
	if err != nil {
		t.Fatalf("a borrowed store refused the configuration it is documented to read: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
}
