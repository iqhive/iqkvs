#!/bin/sh
# Starts the SQL servers of compose.yml beside this script: makes a throwaway
# CA, a server certificate it signs and a self-signed one, and the directories
# the sockets appear in, all under DIR, then brings the servers up and waits for
# them. It prints the variables the SQL suites read, one NAME=value a line, so a
# workflow appends them to $GITHUB_ENV and a person evals them with export.
#
#     dev/integration/sqlci/up.sh DIR [SERVICE...]
#     IQKVS_SQLCI_DIR=DIR docker compose -f dev/integration/sqlci/compose.yml down -v
#
# With no SERVICE it starts all five; a later call with the same DIR starts
# others with the same certificates. The certificates live for two days and
# name 127.0.0.1 and localhost, which is what the tests dial. COMPOSE_PROJECT_NAME
# gives the servers a project of their own beside another stack.
#
# Where the docker daemon sees DIR under another path (this shell in a
# container of its own with the home directory mounted), name that path in
# IQKVS_SQLCI_HOST_DIR; the printed paths stay this shell's. Keep DIR short: a
# socket's path, DIR/sock/mariadb/mysqld.sock the longest, must fit in the 108
# bytes Linux allows one, or the dial fails with "invalid argument".
set -eu

dir=${1:?usage: up.sh DIR [SERVICE...]}
shift
mkdir -p "$dir"
dir=$(cd "$dir" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
c=$dir/certs

if [ ! -f "$c/ca.crt" ]; then
	mkdir -p "$c" "$dir/sock/pg" "$dir/sock/mysql" "$dir/sock/mariadb"
	# The servers run as users of their own images and create their sockets
	# here, and take the directories over, so this happens once for a DIR.
	chmod 1777 "$dir/sock/pg" "$dir/sock/mysql" "$dir/sock/mariadb"
	{
		openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=iqkvs-throwaway-ca \
			-addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
			-keyout "$c/ca.key" -out "$c/ca.crt"
		openssl req -newkey rsa:2048 -nodes -subj /CN=localhost \
			-keyout "$c/server-ca.key" -out "$c/server-ca.csr"
		printf '%s\n' 'subjectAltName=IP:127.0.0.1,DNS:localhost' 'basicConstraints=CA:FALSE' \
			'keyUsage=digitalSignature,keyEncipherment' 'extendedKeyUsage=serverAuth' >"$c/ext.cnf"
		openssl x509 -req -in "$c/server-ca.csr" -CA "$c/ca.crt" -CAkey "$c/ca.key" -CAcreateserial \
			-days 2 -extfile "$c/ext.cnf" -out "$c/server-ca.crt"
		openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
			-addext subjectAltName=IP:127.0.0.1,DNS:localhost \
			-keyout "$c/server-self.key" -out "$c/server-self.crt"
	} >/dev/null 2>&1
	# MySQL reads its key as its own user; PostgreSQL's entrypoint copies its
	# own to 0600. Nothing else is signed by these keys.
	chmod 644 "$c"/*.key
fi

IQKVS_SQLCI_DIR=${IQKVS_SQLCI_HOST_DIR:-$dir} docker compose -f "$here/compose.yml" up --wait --quiet-pull "$@" >&2

cat <<EOF
IQKVS_SQLCI_DIR=$dir
IQKVS_POSTGRES_TLS_CA_ADDR=127.0.0.1:25420
IQKVS_POSTGRES_TLS_SELF_ADDR=127.0.0.1:25421
IQKVS_POSTGRES_TLS_CA_ROOT=$c/ca.crt
IQKVS_MYSQL_TLS_CA_ADDR=127.0.0.1:23385
IQKVS_MYSQL_NOTLS_ADDR=127.0.0.1:23386
IQKVS_MYSQL_TLS_CA_ROOT=$c/ca.crt
IQKVS_POSTGRES_SOCKET_DIR=$dir/sock/pg
IQKVS_MYSQL_SOCKET=$dir/sock/mysql/mysqld.sock
IQKVS_MARIADB_SOCKET=$dir/sock/mariadb/mysqld.sock
EOF
