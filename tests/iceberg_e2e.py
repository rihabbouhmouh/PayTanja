"""Local integration test. Each invocation creates or verifies one retained test table."""

import argparse
from decimal import Decimal
import re
from uuid import uuid4

from batch.spark_session import CATALOG, NAMESPACES, create_spark, initialize_namespaces, warehouse_path

EXPECTED = [
    ("TX001", Decimal("12.30"), 1767225600000001),
    ("TX002", Decimal("45.67"), 1767225600000002),
]


def verify_contents(spark, table, count):
    schema = spark.table(table).schema.simpleString()
    assert schema == "struct<tx_id:string,montant:decimal(18,2),event_time:timestamp>", schema
    rows = spark.sql(f"""
        SELECT tx_id, montant, unix_micros(event_time) AS us
        FROM {table} ORDER BY tx_id
    """).collect()
    assert [tuple(row) for row in rows] == EXPECTED[:count], rows
    print("PASS", schema, rows, flush=True)


def snapshots(spark, table):
    rows = spark.sql(f"""
        SELECT snapshot_id, parent_id, operation, manifest_list
        FROM {table}.snapshots ORDER BY committed_at
    """).collect()
    assert rows and all(row.manifest_list for row in rows)
    print("Snapshots:", [(r.snapshot_id, r.parent_id, r.operation) for r in rows])
    return rows


def write_probe(spark, table):
    initialize_namespaces(spark)
    initialize_namespaces(spark)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.validation")
    spark.sql(f"""CREATE TABLE {table} (
        tx_id STRING, montant DECIMAL(18,2), event_time TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""")
    spark.sql(f"INSERT INTO {table} VALUES ('TX001', 12.30, TIMESTAMP '2026-01-01 00:00:00.000001')")
    verify_contents(spark, table, 1)
    first = snapshots(spark, table)[0].snapshot_id
    # Spark 4.1 disallows column alias lists on the MERGE source itself.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW probe_input (tx_id, montant, event_time) AS
        VALUES
            ('TX001', 12.30, TIMESTAMP '2026-01-01 00:00:00.000001'),
            ('TX002', 45.67, TIMESTAMP '2026-01-01 00:00:00.000002')
    """)
    merge = f"""
        MERGE INTO {table} AS target
        USING probe_input AS source
        ON target.tx_id = source.tx_id
        WHEN NOT MATCHED THEN INSERT (tx_id, montant, event_time)
        VALUES (source.tx_id, source.montant, source.event_time)
    """
    for attempt in range(1, 4):
        spark.sql(merge)
        print(f"MERGE {attempt}")
        verify_contents(spark, table, 2)
        history = snapshots(spark, table)
        assert any(r.parent_id == first for r in history)


def check_persistence(spark, table):
    namespaces = {row[0] for row in spark.sql(f"SHOW NAMESPACES IN {CATALOG}").collect()}
    assert set(NAMESPACES).issubset(namespaces)
    print("Namespaces:", sorted(namespaces))
    verify_contents(spark, table, 2)
    history = snapshots(spark, table)
    assert len(history) >= 2
    first = history[0].snapshot_id
    assert spark.sql(f"SELECT tx_id FROM {table} VERSION AS OF {first}").collect() == [("TX001",)]
    files = spark.sql(f"SELECT file_path, record_count FROM {table}.files").collect()
    assert sum(f.record_count for f in files) == 2
    print("First snapshot:", first, "contains TX001 only")
    print("Manifest:", history[-1].manifest_list)
    print("Active files:", files)


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", help="Read an existing probe in a fresh application")
    args = parser.parse_args()
    name = args.verify or "probe_" + uuid4().hex[:12]
    if not re.fullmatch(r"probe_[0-9a-f]{12}", name):
        parser.error("Expected probe_<12 hexadecimal digits>")
    table = f"{CATALOG}.validation.{name}"
    spark = create_spark("PayTanja-Iceberg-Verify" if args.verify else "PayTanja-Iceberg-Write")
    try:
        jvm = spark._jvm
        print("Application:", spark.sparkContext.applicationId, "Table:", table, flush=True)
        print("Warehouse:", warehouse_path().as_uri())
        print("Spark:", spark.version, "Scala:", jvm.scala.util.Properties.versionNumberString(),
              "Java:", jvm.java.lang.System.getProperty("java.version"))
        print("Iceberg:", jvm.org.apache.iceberg.IcebergBuild.fullVersion())
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        if not args.verify:
            write_probe(spark, table)
        check_persistence(spark, table)
        print("PASS", "read-only restart" if args.verify else "write and replay", name)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
