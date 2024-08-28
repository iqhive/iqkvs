package driverutil

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"
)

// DefaultTLSMinVersion is the oldest protocol version a driver negotiates when
// its configuration names none.
//
// The versions below it have no configuration that makes them safe, so the
// choice is not offered: MinVersion is validated against this rather than
// clamped to it, because silently raising what an operator asked for hides the
// disagreement until somebody audits the connection.
const DefaultTLSMinVersion = tls.VersionTLS12

// TLS is the transport security every remote driver configures the same way.
//
// the driver contract requires verification on by default with insecure modes
// conspicuously named, and the driver report item 9 requires a secure production
// configuration to be expressible rather than merely recommended, which means
// a private certificate authority and a client certificate have to be here.
// Enabled decides whether the connection is secured at all, which is a
// different question from whether a secured connection is verified: once it is
// on, the zero value of every other field verifies, and InsecureSkipVerify is
// the only field that changes that.
//
// It is one type shared by every driver rather than one per driver, so that an
// operator who has configured transport security for one backend has
// configured it for all of them, and so that a defect in it is fixed once.
type TLS struct {
	// Enabled secures the connection. A driver sets it from its scheme, for
	// example rediss, or from the caller's configuration.
	Enabled bool

	// ServerName is the name the backend's certificate must carry. Empty
	// means the host being dialled, which is what a caller wants unless the
	// backend is reached through an address that is not its name.
	ServerName string

	// RootCAFile and RootCAPEM supply the certificate authority that signs the
	// backend's certificate, for a deployment with a private authority. Empty
	// means the host's own authorities. At most one of the two is set, because
	// a reader should not have to know which of them wins.
	RootCAFile string
	RootCAPEM  []byte

	// ClientCertFile and ClientKeyFile, or ClientCertPEM and ClientKeyPEM,
	// supply the certificate the backend authenticates this client by. Both
	// halves of a pair are set together or neither is.
	//
	// The key is held as bytes rather than as text so that the renderer never
	// prints it: it prints a byte slice's length and never its contents.
	ClientCertFile string
	ClientKeyFile  string
	ClientCertPEM  []byte
	ClientKeyPEM   []byte

	// MinVersion is the oldest protocol version accepted. Zero selects
	// [DefaultTLSMinVersion].
	MinVersion uint16

	// InsecureSkipVerify accepts whatever certificate the backend presents,
	// including one issued by anybody at all for any name at all.
	//
	// It is the single opt-out, and it is named for what it costs rather than
	// for what it enables, because the name is what appears in the
	// configuration a reviewer reads. Anything reached over it is talking to
	// whoever answered.
	InsecureSkipVerify bool
}

// String renders the transport configuration with nothing in it that a log
// must not carry.
//
// It exists because this type is exported and a caller holds one: a key held as
// ClientKeyPEM is a private key, and a struct printed by reflection prints a
// byte slice as its bytes. Rendering it through the same renderer a driver's
// Config.String goes through prints the length instead, and it means the two
// read the same way in a startup log.
func (t TLS) String() string { return Render(t) }

// GoString renders the same text for %#v.
//
// The verb exists to print a value as Go source and there is no Go source for
// this value that is safe to print, so what it prints is the rendering rather
// than a literal. It is kept beside [TLS.Format] because a caller may hold this
// type behind a fmt.GoStringer and ask it directly, and because the two must
// not disagree about what a safe rendering is.
func (t TLS) GoString() string { return Render(t) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type, for the reason [FormatRedacted]
// gives: String answers five verbs and GoString one, and every other verb walks
// the struct and prints ClientKeyPEM as the numbers in a private key.
func (t TLS) Format(f fmt.State, verb rune) { FormatRedacted(f, verb, Render(t)) }

// MarshalJSON renders the same text for encoding/json.
//
// A caller who dumps their whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json would write of this
// type is the client key as base64.
func (t TLS) MarshalJSON() ([]byte, error) { return RedactedJSON(Render(t)) }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string, and the JSON handler
// marshals what it was given, which is how the client key leaves the program as
// the base64 package encoding/json writes a byte slice as. Resolving to text
// first is what stops that, and every handler resolves.
func (t TLS) LogValue() slog.Value { return slog.StringValue(Render(t)) }

// Validate reports a transport configuration that cannot mean what it says.
//
// The check that matters is the first: material configured while Enabled is
// off is an operator who believes the connection is secured when it is
// plaintext, and that belief survives every test that only checks the
// connection works.
func (t TLS) Validate(driver string) error {
	if !t.Enabled {
		switch {
		case t.ServerName != "", t.RootCAFile != "", len(t.RootCAPEM) > 0,
			t.ClientCertFile != "", t.ClientKeyFile != "",
			len(t.ClientCertPEM) > 0, len(t.ClientKeyPEM) > 0, t.MinVersion != 0:
			return InvalidConfig(driver, "TLS.Enabled",
				"is off while transport security is configured; the connection would be plaintext")
		case t.InsecureSkipVerify:
			return InvalidConfig(driver, "TLS.Enabled",
				"is off while verification is switched off; the connection would be plaintext")
		}
		return nil
	}

	switch {
	case t.RootCAFile != "" && len(t.RootCAPEM) > 0:
		return InvalidConfig(driver, "TLS.RootCAFile", "is set beside TLS.RootCAPEM; set one of them")
	case t.ClientCertFile != "" && len(t.ClientCertPEM) > 0:
		return InvalidConfig(driver, "TLS.ClientCertFile", "is set beside TLS.ClientCertPEM; set one of them")
	case t.ClientKeyFile != "" && len(t.ClientKeyPEM) > 0:
		return InvalidConfig(driver, "TLS.ClientKeyFile", "is set beside TLS.ClientKeyPEM; set one of them")
	}

	cert := t.ClientCertFile != "" || len(t.ClientCertPEM) > 0
	key := t.ClientKeyFile != "" || len(t.ClientKeyPEM) > 0
	switch {
	case cert && !key:
		return InvalidConfig(driver, "TLS.ClientKeyFile", "is missing beside a client certificate")
	case key && !cert:
		return InvalidConfig(driver, "TLS.ClientCertFile", "is missing beside a client key")
	}

	if t.MinVersion != 0 && t.MinVersion < DefaultTLSMinVersion {
		return InvalidConfig(driver, "TLS.MinVersion",
			"names a protocol version no configuration makes safe")
	}
	return nil
}

// ClientConfig builds the standard library's configuration, reading whatever
// certificate files the configuration names.
//
// It returns nil when transport security is off, which is what every native
// client takes to mean a plaintext connection, and it returns an error rather
// than a usable configuration for anything it could not read, so that the
// failure arrives at Open rather than at the first handshake.
//
// Nothing it returns in an error comes from key material. A certificate parser
// reports what it saw in the input it rejected, and the input in this case may
// be a private key.
func (t TLS) ClientConfig(driver string) (*tls.Config, error) {
	if err := t.Validate(driver); err != nil {
		return nil, err
	}
	if !t.Enabled {
		return nil, nil
	}

	minVersion := t.MinVersion
	if minVersion == 0 {
		minVersion = DefaultTLSMinVersion
	}
	out := &tls.Config{
		ServerName: t.ServerName,
		MinVersion: minVersion,
		// The field is the whole opt-out, and it is set from the operator's
		// own configuration after Validate has refused every arrangement in
		// which it would be set by accident.
		InsecureSkipVerify: t.InsecureSkipVerify, //nolint:gosec // this is the named opt-out of the driver contract.
	}

	roots, err := t.rootCAs(driver)
	if err != nil {
		return nil, err
	}
	out.RootCAs = roots

	switch {
	case t.ClientCertFile != "":
		pair, err := tls.LoadX509KeyPair(t.ClientCertFile, t.ClientKeyFile)
		if err != nil {
			return nil, InvalidConfig(driver, "TLS.ClientCertFile",
				"and TLS.ClientKeyFile are not a usable certificate and key")
		}
		out.Certificates = []tls.Certificate{pair}
	case len(t.ClientCertPEM) > 0:
		pair, err := tls.X509KeyPair(t.ClientCertPEM, t.ClientKeyPEM)
		if err != nil {
			return nil, InvalidConfig(driver, "TLS.ClientCertPEM",
				"and TLS.ClientKeyPEM are not a usable certificate and key")
		}
		out.Certificates = []tls.Certificate{pair}
	}
	return out, nil
}

// rootCAs builds the certificate pool, or returns nil for the host's own
// authorities.
func (t TLS) rootCAs(driver string) (*x509.CertPool, error) {
	pem := t.RootCAPEM
	if t.RootCAFile != "" {
		// The path is the operator's own configuration, which is the only
		// place a certificate authority can come from.
		b, err := os.ReadFile(t.RootCAFile)
		if err != nil {
			return nil, InvalidConfig(driver, "TLS.RootCAFile", "cannot be read")
		}
		pem = b
	}
	if len(pem) == 0 {
		return nil, nil
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		field := "TLS.RootCAPEM"
		if t.RootCAFile != "" {
			field = "TLS.RootCAFile"
		}
		return nil, InvalidConfig(driver, field, "contains no certificate")
	}
	return pool, nil
}
