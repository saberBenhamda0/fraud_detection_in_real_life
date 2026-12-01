-- Development keyspace. Replication factor 1 matches the single-node cluster.
-- Production choices are documented in docs/cassandra.md.
CREATE KEYSPACE IF NOT EXISTS "{{keyspace}}"
WITH replication = {'class': 'NetworkTopologyStrategy', '{{datacenter}}': 1}
AND durable_writes = true;

-- Latest transactions for one card: partition by card_id, newest timestamp first.
-- transaction_id is part of the key so a replayed insert overwrites the same row.
CREATE TABLE IF NOT EXISTS "{{keyspace}}".transactions_by_card (
    card_id text,
    event_timestamp timestamp,
    transaction_id text,
    merchant_id text,
    amount double,
    currency text,
    city text,
    latitude double,
    longitude double,
    PRIMARY KEY (card_id, event_timestamp, transaction_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC, transaction_id ASC);
