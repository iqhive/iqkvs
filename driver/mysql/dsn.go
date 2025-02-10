package mysql

import (
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// The connection-string schemes this driver answers to, each naming the
// flavour Open expects. Both connect in the best mode the server allows
// unless sslmode or tls says otherwise.
const (
	// Scheme names MySQL.
	Scheme = "mysql"
	// SchemeMariaDB names MariaDB.
	SchemeMariaDB = "mariadb"
)

// tlsAlias reads go-sql-driver's tls parameter as the sslmode it means:
// true verifies fully, false is plaintext, skip-verify demands TLS without
// verification, and preferred is the ladder. Any other value names a TLS
// configuration registered with go-sql-driver, whose registry is
// process-wide, and is refused.
func tlsAlias(v string) (string, error) {
	switch strings.ToLower(v) {
	case "true":
		return "verify-full", nil
	case "false":
		return "disable", nil
	case "skip-verify":
		return "require", nil
	case "preferred":
		return "prefer", nil
	default:
		return "", fmt.Errorf("%w: mysql: tls=%s names a TLS configuration registered with go-sql-driver, "+
			"whose registry is shared by the whole process; set the material in Config.TLS in code and "+
			"choose the mode with sslmode", iqkvs.ErrInvalidArgument, quoteOrEmpty(v))
	}
}

// quoteOrEmpty quotes a parameter value for an error: a tls value is a
// configuration's name, never a credential.
func quoteOrEmpty(v string) string {
	if v == "" {
		return `""`
	}
	return fmt.Sprintf("%q", v)
}

// ConfigFromDSN builds a configuration from a connection string such as
// mysql://kv_app:secret@db.internal:3306/app?table=kv&sslmode=verify-full.
//
// The scheme names the flavour, mysql or mariadb, which Open holds the
// server to. sslmode is read with libpq's vocabulary, prefer by default
// (Config.SSLMode), and libpq's allow is refused naming prefer.
// go-sql-driver's tls parameter is read as the sslmode it means (true,
// false, skip-verify and preferred are verify-full, disable, require and
// prefer); tls beside sslmode, and tls naming a registered configuration,
// are refused. Every other ssl parameter is refused naming the Config.TLS
// field that does its work, because certificate material is set in code.
// Every other parameter maps to one Config field, an unknown one is refused
// by name, and nothing passes through to go-sql-driver. No refusal carries
// the string's password.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	switch u.Scheme {
	case Scheme:
		cfg.Flavour = FlavourMySQL
	case SchemeMariaDB:
		cfg.Flavour = FlavourMariaDB
	default:
		return Config{}, fmt.Errorf("%w: mysql: the scheme %q is not %s or %s",
			iqkvs.ErrInvalidArgument, u.Scheme, Scheme, SchemeMariaDB)
	}
	// Before anything has read the parameters, Unused is every one given.
	for _, name := range u.Query.Unused() {
		if strings.HasPrefix(name, "ssl") && name != "sslmode" {
			return Config{}, fmt.Errorf("%w: mysql: the connection string sets %s, which this driver does not read: %s",
				iqkvs.ErrInvalidArgument, name, sslField(name))
		}
	}
	sslmode, hasSSLMode := u.Query.String("sslmode")
	if hasSSLMode && strings.EqualFold(sslmode, "allow") {
		return Config{}, fmt.Errorf("%w: mysql: sslmode=allow is refused: it tries plaintext before TLS; "+
			"use sslmode=prefer, which tries TLS first and plaintext only when the server offers no TLS",
			iqkvs.ErrInvalidArgument)
	}
	alias := ""
	if v, ok := u.Query.String("tls"); ok {
		if hasSSLMode {
			return Config{}, fmt.Errorf("%w: mysql: the connection string sets both sslmode and tls; set sslmode alone",
				iqkvs.ErrInvalidArgument)
		}
		mode, err := tlsAlias(v)
		if err != nil {
			return Config{}, err
		}
		alias = mode
	}
	if len(u.Hosts) > 1 {
		return Config{}, fmt.Errorf("%w: mysql: the connection string names %d hosts; a store connects to one server",
			iqkvs.ErrInvalidArgument, len(u.Hosts))
	}
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	if alias != "" {
		cfg.SSLMode = alias
	}
	cfg.Database = strings.TrimPrefix(cfg.Database, "/")
	if strings.Contains(cfg.Database, "/") {
		return Config{}, fmt.Errorf("%w: mysql: the connection string's path names more than a database",
			iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// sslField names the Config.TLS field that does what an ssl parameter of
// another client does, or why there is none.
func sslField(name string) string {
	switch name {
	case "sslrootcert", "ssl-ca", "ssl_ca", "sslca":
		return "set Config.TLS.RootCAFile or RootCAPEM in code"
	case "sslcert", "ssl-cert", "ssl_cert":
		return "set Config.TLS.ClientCertFile or ClientCertPEM in code"
	case "sslkey", "ssl-key", "ssl_key":
		return "set Config.TLS.ClientKeyFile or ClientKeyPEM in code"
	case "ssl-mode", "ssl_mode":
		return "the parameter is sslmode, with libpq's values"
	default:
		return "this driver has no equivalent; the TLS material it takes is Config.TLS, set in code"
	}
}
