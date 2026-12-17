"""Opt-in Cassandra integration checks. Run directly, see docs/cassandra.md."""

import argparse
import json
import subprocess
from uuid import UUID

TABLE = "paytanja.transactions_by_card"
CARD_A = "TEST_PHASE1_A"
CARD_B = "TEST_PHASE1_B"


def cql(statement):
    output = subprocess.check_output(
        ["docker", "exec", "cassandra-1", "cqlsh", "-e",
         "CONSISTENCY LOCAL_ONE; " + statement],
        text=True, timeout=60,
    )
    return [json.loads(line) for line in output.splitlines()
            if line.strip().startswith("{")]


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print("PASS", message)


def fixture(card, index):
    # The two newest payments share the same microsecond.
    return dict(carte_id=card, event_time_us=1767225600000000 + min(index, 24),
                tx_id=str(UUID(int=index)), commercant_id="TEST_MERCHANT",
                montant=12.50, devise="MAD", ville="Tanger",
                latitude=35.75, longitude=-5.8)


def insert(row):
    return (f"INSERT INTO {TABLE} ({', '.join(row)}) VALUES "
            "('{carte_id}', {event_time_us}, {tx_id}, '{commercant_id}', "
            "{montant}, '{devise}', '{ville}', {latitude}, {longitude});").format(**row)


def read(card, limit=""):
    return cql(f"SELECT JSON * FROM {TABLE} WHERE carte_id = '{card}' {limit};")


def main(verify_only):
    node, = cql("SELECT JSON data_center, release_version FROM system.local;")
    check(node == {"data_center": "dc_tanger", "release_version": "5.0.9"},
          "Cassandra 5.0.9 in dc_tanger")
    ks, = cql("SELECT JSON replication, durable_writes FROM system_schema.keyspaces "
              "WHERE keyspace_name = 'paytanja';")
    check(ks["durable_writes"] and ks["replication"] == {
        "class": "org.apache.cassandra.locator.NetworkTopologyStrategy",
        "dc_tanger": "1"}, "NetworkTopologyStrategy RF 1 and durable writes")
    columns = cql("SELECT JSON column_name, kind, position, clustering_order, type "
                  "FROM system_schema.columns WHERE keyspace_name = 'paytanja' "
                  "AND table_name = 'transactions_by_card';")
    keys = {(c["kind"], c["position"], c["column_name"], c["type"],
             c["clustering_order"]) for c in columns
            if c["kind"] in ("partition_key", "clustering")}
    check(keys == {("partition_key", 0, "carte_id", "text", "none"),
                   ("clustering", 0, "event_time_us", "bigint", "desc"),
                   ("clustering", 1, "tx_id", "uuid", "asc")}, "primary key and order")

    rows = [fixture(CARD_A, i) for i in range(1, 26)]
    other = fixture(CARD_B, 26)
    expected = [rows[23], rows[24], *reversed(rows[:23])]
    if not verify_only:
        cql(" ".join(map(insert, rows + [other])))
    check(read(CARD_A) == expected, "25 exact rows including sub-millisecond order")
    check(read(CARD_B) == [other], "second card isolated")
    latest = read(CARD_A, "LIMIT 20")
    check(latest == expected[:20], "latest 20 in order")
    check(latest[:2] == rows[23:], "equal timestamps ordered by UUID")
    if not verify_only:
        cql(insert(rows[-1]))
        check(read(CARD_A) == expected, "identical replay leaves 25 unchanged rows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify-only", action="store_true",
                        help="Read existing fixtures without writing any rows")
    main(parser.parse_args().verify_only)
