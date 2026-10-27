package integration

// backendDefault is one address variable the integration target guarantees.
type backendDefault struct {
	// variable is the name a driver suite reads.
	variable string
	// services are the backends the default value must name, in the order it
	// names them, because an address list whose entries moved is a suite
	// talking to the wrong server under the right name.
	services []Service
	// named says the value is a list of name=host:port rather than of
	// addresses, which is the form the Redis matrix takes so that a failure
	// reports the version rather than the port.
	named bool
}

// backendDefaults returns every backend address the documented command has to
// supply, and what each one is an address of.
//
// The variable names are the driver suites' own and are repeated here rather
// than imported, because importing them is exactly what a driver module may
// not do in the other direction: this package is in the development module and
// a driver must not require it. The tests compare these values with the addresses in the compose file.
func backendDefaults() []backendDefault {
	return []backendDefault{
		{
			variable: "IQKVS_REDIS_SERVERS",
			services: []Service{Redis7, Redis8, Valkey8, Valkey9},
			named:    true,
		},
		{
			variable: "IQKVS_REDIS_CLUSTER",
			services: []Service{RedisCluster1, RedisCluster2, RedisCluster3},
		},
		{
			variable: "IQKVS_REDIS_ACL_ADDR",
			services: []Service{RedisACL},
		},
		{
			variable: "IQKVS_MEMCACHED_ADDR",
			services: []Service{Memcached},
		},
		{
			variable: "IQKVS_MEMCACHED_ADDR_SECOND",
			services: []Service{Memcached2},
		},
		{
			variable: "IQKVS_ETCD_ENDPOINTS",
			services: []Service{Etcd36},
		},
		{
			variable: "IQKVS_ETCD_ENDPOINTS_ALT",
			services: []Service{Etcd37},
		},
		{
			variable: "IQKVS_ETCD_CLUSTER",
			services: []Service{EtcdC1, EtcdC2, EtcdC3},
		},
		{
			variable: "IQKVS_DYNAMODB_ADDR",
			services: []Service{DynamoDB},
		},
		{
			variable: "IQKVS_CONSUL_ADDR",
			services: []Service{Consul},
		},
		{
			variable: "IQKVS_FIRESTORE_ADDR",
			services: []Service{Firestore},
		},
		// --- SQL: postgres-base
		{
			variable: "IQKVS_POSTGRES15_ADDR",
			services: []Service{Postgres15},
		},
		{
			variable: "IQKVS_POSTGRES18_ADDR",
			services: []Service{Postgres18},
		},
		// --- SQL: mysql-base
		{
			variable: "IQKVS_MYSQL_ADDR",
			services: []Service{MySQL84},
		},
		{
			variable: "IQKVS_MARIADB_ADDR",
			services: []Service{MariaDB118},
		},
		// --- SQL: coverage
		{
			variable: "IQKVS_MYSQL9_ADDR",
			services: []Service{MySQL9},
		},
		{
			variable: "IQKVS_MARIADB12_ADDR",
			services: []Service{MariaDB12},
		},
		{
			variable: "IQKVS_POSTGRES_PGBOUNCER_ADDR",
			services: []Service{PgBouncer},
		},
	}
}
