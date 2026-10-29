package example

import (
	"log/slog"
	"time"
)

// Protocol selects the wire protocol.
type Protocol string

// Config configures the fixture driver.
//
//dsn:generate scheme=example,examples
type Config struct {
	// Addrs are the servers to contact.
	Addrs []string `dsn:"@host"`
	// Username authenticates the connection.
	Username string `dsn:"@user"`
	// Password authenticates the connection. It is never printed.
	Password string `dsn:"@password,secret"`
	// Dir is the directory holding the data.
	Dir string `dsn:"@path"`

	// Pool is the number of connections to keep.
	Pool int `dsn:"pool"`
	// DialTimeout bounds establishing a connection.
	DialTimeout time.Duration `dsn:"dialtimeout"`
	// TLS encrypts the connection.
	TLS bool `dsn:"tls"`
	// MaxValueBytes rejects values larger than this.
	MaxValueBytes int64 `dsn:"maxvalue,size"`
	// Shards is how many pieces the keyspace is cut into.
	Shards int64 `dsn:"shards"`
	// Protocol selects the wire protocol.
	Protocol Protocol `dsn:"protocol,enum=meta|text|binary"`
	// Tags label the connection.
	Tags []string `dsn:"tags"`
	// Name identifies this store in logs.
	Name string `dsn:"name"`

	// Logger receives lifecycle events, and cannot come from a string.
	Logger *slog.Logger `dsn:"-"`
}
