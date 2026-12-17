-- Run with cqlsh -f /schema.cql. Consistency is a client setting.
CONSISTENCY LOCAL_ONE;

CREATE KEYSPACE IF NOT EXISTS paytanja
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1}
AND durable_writes = true;

-- UTC microseconds avoid losing the producer's sub-millisecond ordering.
CREATE TABLE IF NOT EXISTS paytanja.transactions_by_card (
    carte_id text,
    event_time_us bigint,
    tx_id uuid,
    commercant_id text,
    montant decimal,
    devise text,
    ville text,
    latitude double,
    longitude double,
    PRIMARY KEY ((carte_id), event_time_us, tx_id)
) WITH CLUSTERING ORDER BY (event_time_us DESC, tx_id ASC);
