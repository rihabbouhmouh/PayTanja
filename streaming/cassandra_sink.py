"""Partition-level writes for paytanja.transactions_by_card."""

import os
from dataclasses import dataclass
from itertools import chain

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy

INSERT = """
INSERT INTO transactions_by_card
(carte_id, event_time_us, tx_id, commercant_id, montant, devise, ville,
 latitude, longitude) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


@dataclass(frozen=True)
class CassandraConfig:
    host: str = "127.0.0.1"
    port: int = 9042
    dc: str = "dc_tanger"
    keyspace: str = "paytanja"

    @classmethod
    def from_env(cls):
        return cls(os.getenv("CASSANDRA_HOST", cls.host),
                   int(os.getenv("CASSANDRA_PORT", cls.port)),
                   os.getenv("CASSANDRA_DC", cls.dc))

    def connect_cluster(self):
        profile = ExecutionProfile(
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=self.dc),
            consistency_level=ConsistencyLevel.LOCAL_ONE,
        )
        return Cluster([self.host], port=self.port, protocol_version=5,
                       execution_profiles={EXEC_PROFILE_DEFAULT: profile})


def write_partition(rows, config):
    """One worker-local connection per nonempty partition. Fail the Spark task on error."""
    rows = iter(rows)
    first = next(rows, None)
    if first is None:
        return
    cluster = config.connect_cluster()
    try:
        session = cluster.connect(config.keyspace)
        try:
            prepared = session.prepare(INSERT)
            prepared.consistency_level = ConsistencyLevel.LOCAL_ONE
            for row in chain((first,), rows):
                session.execute(prepared, row)
        finally:
            session.shutdown()
    finally:
        cluster.shutdown()
