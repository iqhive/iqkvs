// Package example is the fixture dsngen generates from, and the proof that
// what it generates compiles and behaves.
//
// It is not a driver. It exists so the generator has a consumer inside the
// repository before any driver does, and so its own test can exercise a real
// parser rather than compare text.
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	example|examples://[user[:password]@]host[,host...]/path[?dialtimeout=&maxvalue=&name=&pool=&protocol=&shards=&tags=&tls=]
//
//	dialtimeout  duration, such as 100ms or 5s  — DialTimeout bounds establishing a connection
//	maxvalue     size, such as 64KiB or 2MB     — MaxValueBytes rejects values larger than this
//	name         string                         — Name identifies this store in logs
//	pool         integer                        — Pool is the number of connections to keep
//	protocol     meta|text|binary               — Protocol selects the wire protocol
//	shards       integer                        — Shards is how many pieces the keyspace is cut into
//	tags         comma-separated list           — Tags label the connection
//	tls          true|false                     — TLS encrypts the connection
//
// dsngen:grammar end
//
// Nothing outside the block is touched.
package example
