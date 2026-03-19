package etcd

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Every duration and count Validate bounds is refused when negative, by the
// field's name, before anything is dialled.
func TestValidateRefusesEveryNegative(t *testing.T) {
	t.Parallel()
	base := Config{Endpoints: []string{"localhost:2379"}}
	if err := base.Validate(); err != nil {
		t.Fatalf("the base configuration is refused: %v", err)
	}
	for field, adjust := range map[string]func(*Config){
		"DialTimeout":          func(c *Config) { c.DialTimeout = -time.Second },
		"KeepAlive":            func(c *Config) { c.KeepAlive = -time.Second },
		"KeepAliveTimeout":     func(c *Config) { c.KeepAliveTimeout = -time.Second },
		"AutoSyncInterval":     func(c *Config) { c.AutoSyncInterval = -time.Second },
		"LeaseBucket":          func(c *Config) { c.LeaseBucket = -time.Second },
		"LeaseHybridThreshold": func(c *Config) { c.LeaseHybridThreshold = -time.Second },
		"MinLeaseTTL":          func(c *Config) { c.MinLeaseTTL = -time.Second },
		"ClockSkewBound":       func(c *Config) { c.ClockSkewBound = -time.Second },
		"HealthTimeout":        func(c *Config) { c.HealthTimeout = -time.Second },
		"ScanBatchSize":        func(c *Config) { c.ScanBatchSize = -1 },
		"MaxKeysPerRequest":    func(c *Config) { c.MaxKeysPerRequest = -1 },
		"MaxTxnOps":            func(c *Config) { c.MaxTxnOps = -1 },
		"MaxRequestBytes":      func(c *Config) { c.MaxRequestBytes = -1 },
		"CASAttempts":          func(c *Config) { c.CASAttempts = -1 },
		"BatchConcurrency":     func(c *Config) { c.BatchConcurrency = -1 },
		"LeaseID":              func(c *Config) { c.LeaseID = 7 },
	} {
		t.Run(field, func(t *testing.T) {
			cfg := base
			adjust(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("Validate returned %v, want ErrInvalidArgument", err)
			}
			// A refusal renders as the field's name, a space and the
			// reason, so the space keeps KeepAlive from matching a refusal
			// of KeepAliveTimeout.
			if !strings.Contains(err.Error(), field+" ") {
				t.Errorf("the refusal does not name %s: %v", field, err)
			}
		})
	}
}

// An endpoint scheme that would make the client library dial without TLS is
// refused: http:// under TLS.Enabled, which the library obeys over the TLS
// configuration, and http:// beside https://, where the first endpoint's
// scheme decides for all of them. The schemes that cannot lose TLS pass.
func TestValidateRefusesASchemeThatDropsTLS(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		endpoints []string
		tlsOn     bool
		refused   bool
	}{
		{"HTTPUnderTLS", []string{"http://etcd.example:2379"}, true, true},
		{"HTTPUnderTLSInCapitals", []string{"HTTP://etcd.example:2379"}, true, true},
		{"HTTPAfterAPlainEndpointUnderTLS", []string{"etcd-1:2379", "http://etcd-2:2379"}, true, true},
		{"HTTPBesideHTTPS", []string{"http://etcd-1:2379", "https://etcd-2:2379"}, false, true},
		{"HTTPWithoutTLS", []string{"http://etcd.example:2379"}, false, false},
		{"HTTPSUnderTLS", []string{"https://etcd.example:2379"}, true, false},
		{"HTTPSWithoutTLS", []string{"https://etcd.example:2379"}, false, false},
		{"NoSchemeUnderTLS", []string{"etcd.example:2379"}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Endpoints: tc.endpoints}
			if tc.tlsOn {
				cfg.TLS = driverutil.TLS{Enabled: true}
			}
			err := cfg.Validate()
			if tc.refused {
				if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "Endpoints ") {
					t.Fatalf("Validate returned %v, want a refusal of Endpoints", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate refused a configuration that cannot lose TLS: %v", err)
			}
		})
	}
}

// An endpoint that names only a host gets etcd's client port; one that names
// a port or a scheme is left as it was, and an IPv6 literal's own colons are
// not taken for a port.
func TestEndpointsGetTheDefaultPort(t *testing.T) {
	t.Parallel()
	cfg := Config{Endpoints: []string{
		"etcd.example", "etcd.example:1234", "[::1]", "[::1]:1234", "http://etcd.example", "[::1",
	}}.normalise()
	want := []string{
		"etcd.example:" + DefaultPort, "etcd.example:1234", "[::1]:" + DefaultPort, "[::1]:1234",
		"http://etcd.example", "[::1",
	}
	if !slices.Equal(cfg.Endpoints, want) {
		t.Errorf("the endpoints became %q, want %q", cfg.Endpoints, want)
	}
}

// The options set what they name, and a %#v rendering is the redacted one.
func TestOptionsSetWhatTheyName(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	cfg := Config{Endpoints: []string{"localhost:2379"}}.apply([]Option{
		WithPrefix("/app"), WithLogger(logger),
	})
	if cfg.Prefix != "/app" || cfg.Logger != logger {
		t.Errorf("the options gave prefix %q and logger %p", cfg.Prefix, cfg.Logger)
	}

	secret := Config{Endpoints: []string{"someone:" + testPassword + "@etcd.example:2379"}, Password: testPassword}
	if got := fmt.Sprintf("%#v", secret); strings.Contains(got, testPassword) {
		t.Errorf("a %%#v rendering of %d bytes holds the password", len(got))
	}
	if got := secret.GoString(); got != secret.String() {
		t.Errorf("GoString and String disagree: %d and %d bytes", len(got), len(secret.String()))
	}
}

// Every option a connection string carries, in its user information, hosts,
// path and query, reaches its field, and a value that is not of the option's
// type is refused rather than ignored.
func TestConnectionStringsSetEveryOption(t *testing.T) {
	t.Parallel()
	u, err := dsn.Parse("etcd://someone:" + testPassword + "@etcd-a:2379,etcd-b:2379/app?name=edge&serializable=true" +
		"&leases=hybrid&leasebucket=20s" +
		"&leasehybrid=40s&minleasettl=5s&clockskew=2s&dialtimeout=3s&keepalive=4s&keepalivetimeout=6s" +
		"&autosync=7s&rejectoldcluster=true&healthtimeout=8s&disablehealthcheck=true&probe=true" +
		"&allowflush=true&batchreads=transaction&batchconcurrency=3&scanbatch=50&maxperrequest=60" +
		"&maxtxnops=10&maxrequestbytes=2MiB&casattempts=9")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		field string
		ok    bool
	}{
		{"Endpoints", slices.Equal(cfg.Endpoints, []string{"etcd-a:2379", "etcd-b:2379"})},
		{"Username", cfg.Username == "someone"},
		{"Password", cfg.Password == testPassword},
		{"Prefix", cfg.Prefix == "/app"},
		{"Name", cfg.Name == "edge"},
		{"Serializable", cfg.Serializable},
		{"Leases", cfg.Leases == LeaseHybrid},
		{"LeaseBucket", cfg.LeaseBucket == 20*time.Second},
		{"LeaseHybridThreshold", cfg.LeaseHybridThreshold == 40*time.Second},
		{"MinLeaseTTL", cfg.MinLeaseTTL == 5*time.Second},
		{"ClockSkewBound", cfg.ClockSkewBound == 2*time.Second},
		{"DialTimeout", cfg.DialTimeout == 3*time.Second},
		{"KeepAlive", cfg.KeepAlive == 4*time.Second},
		{"KeepAliveTimeout", cfg.KeepAliveTimeout == 6*time.Second},
		{"AutoSyncInterval", cfg.AutoSyncInterval == 7*time.Second},
		{"RejectOldCluster", cfg.RejectOldCluster},
		{"HealthTimeout", cfg.HealthTimeout == 8*time.Second},
		{"DisableHealthCheck", cfg.DisableHealthCheck},
		{"ProbeServer", cfg.ProbeServer != nil && *cfg.ProbeServer},
		{"AllowFlush", cfg.AllowFlush},
		{"BatchReads", cfg.BatchReads == BatchReadTransaction},
		{"BatchConcurrency", cfg.BatchConcurrency == 3},
		{"ScanBatchSize", cfg.ScanBatchSize == 50},
		{"MaxKeysPerRequest", cfg.MaxKeysPerRequest == 60},
		{"MaxTxnOps", cfg.MaxTxnOps == 10},
		{"MaxRequestBytes", cfg.MaxRequestBytes == 2<<20},
		{"CASAttempts", cfg.CASAttempts == 9},
	} {
		if !check.ok {
			t.Errorf("the connection string did not set %s", check.field)
		}
	}

	for _, bad := range []string{
		"serializable=perhaps", "leases=sometimes", "leasebucket=soon", "leasehybrid=soon", "minleasettl=soon",
		"clockskew=soon", "dialtimeout=soon", "keepalive=soon", "keepalivetimeout=soon", "autosync=soon",
		"rejectoldcluster=perhaps", "healthtimeout=soon", "disablehealthcheck=perhaps", "probe=perhaps",
		"allowflush=perhaps", "batchreads=sometimes", "batchconcurrency=many", "scanbatch=many", "maxperrequest=many", "casattempts=many", "maxtxnops=many",
		"maxrequestbytes=lots",
	} {
		u, err := dsn.Parse("etcd://localhost:2379?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v, want ErrInvalidArgument", bad, err)
		}
	}
}
