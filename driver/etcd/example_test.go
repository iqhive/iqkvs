package etcd_test

import (
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs/driver/etcd"
)

// ExampleConfig_String shows what a configuration may be written to a startup
// log as.
//
// It decides field by field what may be written rather than finding secrets in
// text that has already been written, which is why a password never appears
// here whatever it is set to.
//
// This example needs no cluster. Opening one does; see the driver's
// documentation and dev/integration/compose.yml.
func ExampleConfig_String() {
	cfg := etcd.Config{
		Endpoints: []string{"etcd-1:2379", "etcd-2:2379"},
		Username:  "iqkvs",
		Password:  "s3cr3t",
		Prefix:    "app/",
	}

	rendered := cfg.String()
	fmt.Println(strings.Contains(rendered, "s3cr3t"))
	fmt.Println(strings.Contains(rendered, "iqkvs"))

	// Output:
	// false
	// true
}

// ExampleTLS shows transport security written the way a program outside this
// repository writes it: in the same composite literal as the rest of the
// configuration, with a private certificate authority and a client
// certificate, and with verification left on because nothing here turns it off.
//
// Validate reads no file, so this runs without the certificates it names;
// Open reads them, and refuses a path it cannot read before it dials.
func ExampleTLS() {
	cfg := etcd.Config{
		Endpoints: []string{"etcd-0.internal:2379", "etcd-1.internal:2379"},
		Prefix:    "/myapp/",
		TLS: etcd.TLS{
			Enabled:        true,
			ServerName:     "etcd.internal",
			RootCAFile:     "/etc/myapp/etcd-ca.pem",
			ClientCertFile: "/etc/myapp/etcd-client.pem",
			ClientKeyFile:  "/etc/myapp/etcd-client-key.pem",
		},
	}
	fmt.Println(cfg.Validate() == nil)

	// Output:
	// true
}
