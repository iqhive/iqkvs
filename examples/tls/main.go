// Command tls opens a remote store over transport security, with the server's
// certificate verified against a private certificate authority, and shows that
// a client which does not trust that authority is refused.
//
// Three things make a connection secure, and they are the same for every
// driver that has a transport: trust the authority that issued the server's
// certificate, name the server the certificate must be for, and let nothing
// turn verification off. The rest of what a production program does is here
// too: a bound on every wait, a stated requirement checked before the store is
// used, and an enumeration that is bounded.
//
// The store is driver/bigtable, because its client library ships an in-memory
// server that can be put behind TLS, so the program runs with nothing started.
// With no flags it creates an authority that exists only in this process,
// issues bttest a certificate from it, provisions a table and opens the store,
// which is how the examples' own test runs it. With -endpoint, -ca and the
// table's names it connects to a Bigtable endpoint whose certificate a private
// authority issued, such as a proxy in front of an instance, with the
// credentials the environment supplies. A program connecting to Bigtable's own
// endpoint needs none of the transport options, because the client library
// verifies Google's certificate against the host's authorities by default.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
)

func main() {
	endpoint := flag.String("endpoint", "", "the endpoint as host:port; empty starts an in-memory server behind TLS")
	caFile := flag.String("ca", "", "the PEM file holding the authority that issued the endpoint's certificate")
	serverName := flag.String("server-name", "", "the name the endpoint's certificate is for; empty means the endpoint's host")
	project := flag.String("project", "", "the project")
	instance := flag.String("instance", "", "the instance")
	table := flag.String("table", "sessions", "the table, which must exist")
	flag.Parse()

	ctx := context.Background()
	var err error
	switch *endpoint {
	case "":
		err = runInProcess(ctx)
	default:
		err = runAgainst(ctx, *endpoint, *caFile, *serverName, *project, *instance, *table)
	}
	if err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

// runAgainst connects to an endpoint the operator names.
func runAgainst(ctx context.Context, endpoint, caFile, serverName, project, instance, table string) error {
	if caFile == "" {
		return errors.New("-ca names no authority; an endpoint with a publicly issued certificate needs no transport options at all")
	}
	pem, err := os.ReadFile(filepath.Clean(caFile))
	if err != nil {
		return fmt.Errorf("reading the authority: %w", err)
	}
	authority := x509.NewCertPool()
	if !authority.AppendCertsFromPEM(pem) {
		return fmt.Errorf("%s holds no certificate", caFile)
	}
	if serverName == "" {
		if serverName, _, err = net.SplitHostPort(endpoint); err != nil {
			return fmt.Errorf("the endpoint is not host:port: %w", err)
		}
	}
	// The client library authenticates with the credentials the environment
	// supplies, such as the service account a workload runs as.
	opts := transport(endpoint, authority, serverName)
	return use(ctx, bigtable.Config{Project: project, Instance: instance, Table: table, ClientOptions: opts, OpenTimeout: 5 * time.Second})
}

// transport returns the client options that put the connection behind TLS,
// with the server's certificate verified against authority and required to be
// for serverName.
//
// There is no InsecureSkipVerify here and there is no path through this
// program that sets it: a connection that accepts any certificate is a
// connection to whoever answers.
func transport(endpoint string, authority *x509.CertPool, serverName string) []option.ClientOption {
	return []option.ClientOption{
		option.WithEndpoint(endpoint),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs:    authority,
			ServerName: serverName,
			MinVersion: tls.VersionTLS12,
		}))),
	}
}

// use opens the store and does what a production program does with it.
func use(ctx context.Context, cfg bigtable.Config) error {
	// The client library reads this variable itself, and when it is set it
	// connects to whatever it names with neither transport security nor
	// authentication, whatever the options say.
	if os.Getenv("BIGTABLE_EMULATOR_HOST") != "" {
		return errors.New("BIGTABLE_EMULATOR_HOST is set, which would turn transport security off")
	}

	store, err := bigtable.Open(ctx, cfg)
	if err != nil {
		return fmt.Errorf("opening the store: %w", err)
	}
	defer func() { _ = store.Close() }()

	// A bound on every operation, for the calls whose context carries no
	// deadline of its own.
	bounded := iqkvs.WithTimeout(store, 2*time.Second)

	// What this program needs, stated rather than assumed, and checked before
	// anything is written.
	if err := iqkvs.Require(bounded, iqkvs.Requirements{
		Capabilities:   iqkvs.CapConditional | iqkvs.CapScan,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Replicated,
		Strict:         true,
	}); err != nil {
		return err
	}

	for _, key := range []string{"session/1", "session/2"} {
		if err := bounded.Set(ctx, key, []byte("payload")); err != nil {
			return err
		}
	}

	// An enumeration is bounded. Unbounded exists, and a program that wants
	// every row of a large prefix should have to say so.
	listed := 0
	for _, err := range bounded.Keys(ctx, iqkvs.ScanOptions{Prefix: "session/", Limit: 100}) {
		if err != nil {
			return err
		}
		listed++
	}
	fmt.Printf("opened %s over TLS with the server verified, wrote 2 sessions and listed %d\n", cfg.Table, listed)
	return nil
}

// runInProcess stands up a server behind TLS with a certificate from an
// authority of this process's own, and connects to it twice: once trusting
// that authority, and once trusting only the host's, which must be refused.
func runInProcess(ctx context.Context) error {
	authority, serverCert, err := newAuthority("bigtable.internal")
	if err != nil {
		return err
	}
	srv, err := bttest.NewServer("127.0.0.1:0", grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
		MinVersion:   tls.VersionTLS12,
	})))
	if err != nil {
		return err
	}
	defer srv.Close()

	// The in-memory server has no authentication, which a real endpoint has.
	// Against one, this option is the line that goes.
	opts := append(transport(srv.Addr, authority, "bigtable.internal"), option.WithoutAuthentication())
	cfg := bigtable.Config{Project: "example", Instance: "example", Table: "sessions", ClientOptions: opts, OpenTimeout: 5 * time.Second}
	if err := provision(ctx, cfg); err != nil {
		return fmt.Errorf("provisioning: %w", err)
	}
	if err := use(ctx, cfg); err != nil {
		return err
	}

	// The same server, from a client that trusts only the host's authorities.
	// The handshake fails before a request is sent, and Open says so.
	untrusted := cfg
	untrusted.ClientOptions = append(transport(srv.Addr, nil, "bigtable.internal"), option.WithoutAuthentication())
	store, err := bigtable.Open(ctx, untrusted)
	if err == nil {
		_ = store.Close()
		return errors.New("a client that does not trust the server's authority was let in")
	}
	fmt.Println("a client that does not trust the server's authority was refused")
	return nil
}

// provision creates the table and the family the driver's default layout
// uses. examples/bigtable-admin is the program that does this for a real
// instance, with an administrator's credentials, which a service should not
// hold.
func provision(ctx context.Context, cfg bigtable.Config) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	admin, err := bt.NewAdminClient(ctx, cfg.Project, cfg.Instance, cfg.ClientOptions...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, admin.Close()) }()
	if err := admin.CreateTable(ctx, cfg.Table); err != nil {
		return err
	}
	return admin.CreateColumnFamily(ctx, cfg.Table, bigtable.DefaultFamily)
}

// newAuthority creates a certificate authority that exists only in this
// process, and a certificate it issued for name and for the loopback address.
//
// A deployment's authority is a file the operator distributes and its private
// key is nowhere near the program; this one is created here so that the
// program has something to verify against without anything installed.
func newAuthority(name string) (*x509.CertPool, tls.Certificate, error) {
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs example authority"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, tls.Certificate{}, err
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		return nil, tls.Certificate{}, err
	}

	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return pool, tls.Certificate{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}, nil
}
