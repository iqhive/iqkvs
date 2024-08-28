package driverutil_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// selfSigned makes a certificate and its key, so that the loading paths are
// exercised with material a certificate parser accepts rather than only with
// material it rejects.
func selfSigned(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating a certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshalling a key: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

// the driver contract requires verification on by default. The zero value of every
// field other than the opt-out is what a driver gets when nobody configured
// anything, so it is the value that has to verify.
func TestTransportZeroValueVerifies(t *testing.T) {
	cfg, err := driverutil.TLS{Enabled: true}.ClientConfig("redis")
	if err != nil {
		t.Fatalf("the zero configuration was refused: %v", err)
	}
	if cfg == nil {
		t.Fatal("transport security was on and no configuration was built")
	}
	if cfg.InsecureSkipVerify {
		t.Error("the zero configuration does not verify")
	}
	if cfg.MinVersion != driverutil.DefaultTLSMinVersion {
		t.Errorf("the minimum version is %#x", cfg.MinVersion)
	}
	if cfg.RootCAs != nil {
		t.Error("the zero configuration replaced the host's own authorities")
	}

	plain, err := driverutil.TLS{}.ClientConfig("redis")
	if err != nil {
		t.Fatalf("an unsecured connection was refused: %v", err)
	}
	if plain != nil {
		t.Error("transport security was off and a configuration was built anyway")
	}
}

// The clause is that there is one opt-out and it is the named one. This holds
// every other field to it, by setting each field in turn together with whatever
// partner the validator requires of it, so that a field added later is covered
// without anybody remembering to extend the test.
//
// The partner is what makes this decide anything. Most of these fields are
// refused when they are set alone: a client certificate without its key, a key
// without its certificate, an authority file that names nothing. A subtest that
// treated a refusal as nothing to check would return before asserting anything,
// so the clause would be met in name for every field the validator will not
// accept on its own, which is most of them. A field this test does not know how
// to set fails it and says which, which is the honest answer for a field nobody
// has held to the clause yet.
func TestOnlyTheNamedFieldTurnsVerificationOff(t *testing.T) {
	certPEM, keyPEM := selfSigned(t)
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	typ := reflect.TypeFor[driverutil.TLS]()
	for i := range typ.NumField() {
		field := typ.Field(i)
		if field.Name == "Enabled" {
			continue
		}
		t.Run(field.Name, func(t *testing.T) {
			cfg := driverutil.TLS{Enabled: true}
			switch field.Name {
			case "ServerName":
				cfg.ServerName = "backend.internal"
			case "RootCAFile":
				cfg.RootCAFile = certFile
			case "RootCAPEM":
				cfg.RootCAPEM = certPEM
			case "ClientCertFile", "ClientKeyFile":
				cfg.ClientCertFile, cfg.ClientKeyFile = certFile, keyFile
			case "ClientCertPEM", "ClientKeyPEM":
				cfg.ClientCertPEM, cfg.ClientKeyPEM = certPEM, keyPEM
			case "MinVersion":
				cfg.MinVersion = tls.VersionTLS13
			case "InsecureSkipVerify":
				cfg.InsecureSkipVerify = true
			default:
				t.Fatalf("the field %s of kind %v was added and this test does not know what to set it to, so it is not held to the clause",
					field.Name, field.Type.Kind())
			}
			if reflect.ValueOf(cfg).Field(i).IsZero() {
				t.Fatalf("%s was left at its zero value, so this decides nothing about it", field.Name)
			}

			built, err := cfg.ClientConfig("redis")
			if err != nil {
				t.Fatalf("a configuration with %s set was refused, so the clause is unchecked for that field: %v", field.Name, err)
			}
			if built.InsecureSkipVerify != (field.Name == "InsecureSkipVerify") {
				t.Errorf("setting %s left InsecureSkipVerify %v", field.Name, built.InsecureSkipVerify)
			}
			if built.MinVersion < driverutil.DefaultTLSMinVersion {
				t.Errorf("setting %s left the minimum version at %#x", field.Name, built.MinVersion)
			}
		})
	}
}

// Material configured while transport security is off is an operator who
// believes the connection is secured when it is plaintext, and that belief
// survives every test that only checks the connection works.
func TestTransportRefusesConfigurationThatCannotMeanWhatItSays(t *testing.T) {
	certPEM, keyPEM := selfSigned(t)

	cases := []struct {
		name string
		cfg  driverutil.TLS
	}{
		{"material without transport security", driverutil.TLS{RootCAPEM: certPEM}},
		{"verification off without transport security", driverutil.TLS{InsecureSkipVerify: true}},
		{"a name to verify without transport security", driverutil.TLS{ServerName: "backend"}},
		{
			"an authority given twice",
			driverutil.TLS{Enabled: true, RootCAPEM: certPEM, RootCAFile: "/dev/null"},
		},
		{
			"a certificate without its key",
			driverutil.TLS{Enabled: true, ClientCertPEM: certPEM},
		},
		{
			"a key without its certificate",
			driverutil.TLS{Enabled: true, ClientKeyPEM: keyPEM},
		},
		{
			"a protocol version no configuration makes safe",
			driverutil.TLS{Enabled: true, MinVersion: tls.VersionTLS10},
		},
		{
			"an authority that is not a certificate",
			driverutil.TLS{Enabled: true, RootCAPEM: []byte("not a certificate")},
		},
		{
			"an authority file that is not there",
			driverutil.TLS{Enabled: true, RootCAFile: filepath.Join(t.TempDir(), "absent.pem")},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := c.cfg.ClientConfig("redis")
			if err == nil {
				// The built configuration is described rather than printed:
				// several of these cases supply key material, and package
				// fmt's walk of a *tls.Config reaches the private key behind
				// a loaded certificate and writes it out in full.
				t.Fatalf("it was accepted and built a configuration with minimum version %#x, %d certificates and InsecureSkipVerify %v",
					cfg.MinVersion, len(cfg.Certificates), cfg.InsecureSkipVerify)
			}
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) {
				t.Fatalf("the refusal is not structured: %v", err)
			}
			if opErr.Kind != iqkvs.KindInvalid {
				t.Errorf("the refusal is kind %v", opErr.Kind)
			}
		})
	}
}

// The material paths are worth their own check, because a configuration that
// refuses everything would pass the refusal table above.
func TestTransportLoadsTheMaterialItIsGiven(t *testing.T) {
	certPEM, keyPEM := selfSigned(t)
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	fromBytes, err := driverutil.TLS{
		Enabled:       true,
		ServerName:    "backend.internal",
		RootCAPEM:     certPEM,
		ClientCertPEM: certPEM,
		ClientKeyPEM:  keyPEM,
	}.ClientConfig("redis")
	if err != nil {
		t.Fatalf("material given as bytes was refused: %v", err)
	}
	if fromBytes.RootCAs == nil || len(fromBytes.Certificates) != 1 {
		t.Errorf("material given as bytes was not loaded: the root pool was built (%t) and %d client certificates were loaded, wanting a pool and one certificate; the configuration is not printed here because package fmt's walk of it reaches the private key",
			fromBytes.RootCAs != nil, len(fromBytes.Certificates))
	}
	if fromBytes.ServerName != "backend.internal" {
		t.Errorf("the name to verify is %q", fromBytes.ServerName)
	}

	fromFiles, err := driverutil.TLS{
		Enabled:        true,
		RootCAFile:     certFile,
		ClientCertFile: certFile,
		ClientKeyFile:  keyFile,
	}.ClientConfig("sample")
	if err != nil {
		t.Fatalf("material given as files was refused: %v", err)
	}
	if fromFiles.RootCAs == nil || len(fromFiles.Certificates) != 1 {
		t.Errorf("material given as files was not loaded: the root pool was built (%t) and %d client certificates were loaded, wanting a pool and one certificate; the configuration is not printed here because package fmt's walk of it reaches the private key",
			fromFiles.RootCAs != nil, len(fromFiles.Certificates))
	}
}

// A private key is what a certificate parser reports back when it rejects one,
// so the refusal is the driver's own sentence and not the parser's.
func TestTransportRefusalCarriesNoKeyMaterial(t *testing.T) {
	certPEM, _ := selfSigned(t)
	secret := "-----BEGIN EC PRIVATE KEY-----\nSUPERSECRETKEYMATERIAL\n-----END EC PRIVATE KEY-----\n"

	_, err := driverutil.TLS{
		Enabled:       true,
		ClientCertPEM: certPEM,
		ClientKeyPEM:  []byte(secret),
	}.ClientConfig("redis")
	if err == nil {
		t.Fatal("unusable key material was accepted")
	}
	// The refusal is described and not quoted. It fires exactly when the
	// refusal repeats the key material it was given, so quoting it writes that
	// material into a test log, which is read by more people than a production
	// log. What was found and how long the message is are what a reader needs.
	for _, part := range []struct{ what, text string }{
		{"the body of the key", "SUPERSECRETKEYMATERIAL"},
		{"the key's PEM header", "PRIVATE KEY"},
	} {
		if strings.Contains(err.Error(), part.text) {
			t.Errorf("the refusal repeats %s, in a message of %d bytes that is not printed here", part.what, len(err.Error()))
		}
	}
}
