#!/usr/bin/env bash
set -euo pipefail

KEYSPACE="${CASSANDRA_KEYSPACE:-paytanja}"
echo "Waiting for Cassandra..."
for _ in $(seq 1 60); do
  if cqlsh cassandra -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; then
    break
  fi
  sleep 3
done

cqlsh cassandra -e "CREATE KEYSPACE IF NOT EXISTS ${KEYSPACE} WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"
sed "s/paytanja/${KEYSPACE}/g" /schema/schema.cql >/tmp/paytanja-schema.cql
cqlsh cassandra -k "${KEYSPACE}" -f /tmp/paytanja-schema.cql
