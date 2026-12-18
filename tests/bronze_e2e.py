"""Opt-in bounded local test. Run with PYTHONPATH=. python tests/bronze_e2e.py."""

from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
from time import monotonic, sleep, time_ns
from unittest.mock import patch
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.errors import StreamingQueryException

from batch import bronze
from batch.spark_session import create_spark
from producer.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_PRODUCER_CONFIG
from streaming.cassandra_sink import CassandraConfig
from streaming.storage import start_storage

RUN = uuid4().hex[:12]
TOPIC = f"test_bronze_{RUN}"
ROOT = Path.home() / "paytanja_data" / "bronze_tests" / RUN
V1, V2 = ROOT / "storage_v1", ROOT / "storage_v2"
CONFIG = replace(CassandraConfig.from_env(), keyspace=TOPIC)
T = bronze.NS + ".transactions"
R = bronze.NS + ".raw_transactions"
Q = bronze.NS + ".quarantine"


def fixture(i):
    return dict(tx_id=str(uuid4()), carte_id=f"TEST_{RUN}_{i % 12}",
                commercant_id="TEST_M", timestamp="2026-01-01T00:00:00.000001Z",
                montant=15.27, devise="MAD", ville="Tanger", latitude=35.75,
                longitude=-5.8, fraude_injectee=False, type_fraude_injectee=None)


def send(producer, items, history, rate=None):
    errors = []
    start = monotonic()
    for i, item in enumerate(items):
        if rate:
            sleep(max(0, start + i / rate - monotonic()))
        key, value = ((item["carte_id"].encode(), json.dumps(item).encode())
                      if isinstance(item, dict) else item)
        timestamp = time_ns() // 1000000

        def callback(error, msg, data=(key, value, timestamp)):
            if error:
                errors.append(error)
            else:
                history[msg.partition(), msg.offset()] = data

        producer.produce(TOPIC, key=key, value=value, timestamp=timestamp, on_delivery=callback)
        producer.poll(0)
    pending = producer.flush(30)
    assert not pending and not errors, (pending, errors)


def query(spark, combined=True, bounded=True):
    return start_storage(spark, root=V2 if combined else V1, topic=TOPIC,
                         config=CONFIG, legacy=V1 if combined else None,
                         available_now=bounded, bronze=combined)


def drain(spark, combined=True, failure=None):
    stream = query(spark, combined)
    try:
        try:
            done = stream.awaitTermination(180)
        except StreamingQueryException as exc:
            if not failure or failure not in str(exc):
                raise
            assert not (V2 / "checkpoint/commits/0").exists()
            print("PASS Spark reported", failure, "batch 0 uncommitted")
        else:
            assert done and not failure, stream.status
        return stream.id
    finally:
        if stream.isActive:
            stream.stop()


def cassandra_ids(session):
    rows = list(session.execute(f"SELECT tx_id FROM {TOPIC}.transactions_by_card"))
    ids = {str(row.tx_id) for row in rows}
    assert len(rows) == len(ids)
    return ids


def refresh(spark):
    # foreachBatch uses a separate Spark SQL session from this observer.
    for table in (R, T, Q):
        spark.catalog.refreshTable(table)


def verify(spark, session, expected, history):
    refresh(spark)
    rows = spark.sql(f"SELECT *, unix_micros(event_time) AS us FROM {T}").collect()
    assert {r.tx_id for r in rows} == set(expected) == cassandra_ids(session)
    assert len(rows) == len(expected)
    for row in rows:
        item = expected[row.tx_id]
        for name, value in item.items():
            assert row[name] == (Decimal(str(value)) if name == "montant" else value), name
        assert row.us == row.event_time_us
        assert row.us == (1767225600000001 if item["timestamp"].startswith("2026")
                          else 1577836800000123)
        assert json.loads(row.payload) == item
    raw = spark.sql(f"SELECT *, unix_millis(kafka_timestamp) AS ms FROM {R}").collect()
    assert len(raw) == len(history)
    assert len({r.source_id for r in raw}) == 1
    assert len({(r.kafka_partition, r.kafka_offset) for r in raw}) == len(raw)
    for r in raw:
        assert r.topic == TOPIC and r.kafka_timestamp_type == 0
        assert (r.kafka_key, r.payload, r.ms) == history[r.kafka_partition, r.kafka_offset]
    rejected = spark.table(Q).collect()
    assert len(rejected) == 2
    assert any(r.reason == "conflicting tx_id" for r in rejected)
    assert any(r.payload == b"{bad-json" for r in rejected)
    for r in rejected:
        assert r.payload == history[r.kafka_partition, r.kafka_offset][1]
    print(f"PASS reconciliation valid={len(rows)} Cassandra={len(rows)} raw={len(raw)} rejects=2")


def exercise(spark, session):
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    spec = NewTopic(TOPIC, num_partitions=6, replication_factor=3,
                    config={"min.insync.replicas": "2"})
    admin.create_topics([spec])[TOPIC].result(45)
    producer = Producer(KAFKA_PRODUCER_CONFIG)
    history = {}
    normal = fixture(0)
    fraud = dict(fixture(1), fraude_injectee=True, type_fraude_injectee="rafale")
    send(producer, [normal, normal, fraud, (b"BAD", b"{bad-json")], history)
    # Seed a real Cassandra-only checkpoint, then backfill it without advancing it.
    drain(spark, combined=False)
    assert cassandra_ids(session) == {normal["tx_id"], fraud["tx_id"]}
    old = {p: sha256(p.read_bytes()).digest() for p in V1.rglob("*") if p.is_file()}
    new = fixture(2)
    send(producer, [new, dict(normal, montant=42.01)], history)
    expected = {r["tx_id"]: r for r in [normal, fraud, new]}
    real_merge = bronze._merge

    def fail_merge(context, name, records, keys):
        if name == "transactions":
            raise RuntimeError("injected-transaction-merge-failure")
        real_merge(context, name, records, keys)

    with patch.object(bronze, "_merge", fail_merge):
        identity = drain(spark, failure="injected-transaction-merge-failure")
    assert cassandra_ids(session) == set(expected)
    refresh(spark)
    assert spark.table(T).count() == 0 and spark.table(R).count() == 6
    print("PASS Cassandra succeeded before failed transaction MERGE")
    real_write = bronze.write_bronze

    def fail_after(*args):
        real_write(*args)
        raise RuntimeError("injected-before-checkpoint")

    with patch.object(bronze, "write_bronze", fail_after):
        assert drain(spark, failure="injected-before-checkpoint") == identity
    verify(spark, session, expected, history)
    assert drain(spark) == identity
    assert (V2 / "checkpoint/commits/0").exists()
    verify(spark, session, expected, history)
    late = dict(fixture(3), timestamp="2020-01-01T00:00:00.000123Z")
    send(producer, [normal, late], history)
    expected[late["tx_id"]] = late
    assert drain(spark) == identity
    verify(spark, session, expected, history)
    assert old == {p: sha256(p.read_bytes()).digest() for p in V1.rglob("*") if p.is_file()}
    print("PASS preserved v1, same v2 query ID", identity, "downtime replay and late event")

    load = [fixture(i) for i in range(1800)]
    stream = query(spark, bounded=False)
    try:
        assert stream.id == identity
        start = monotonic()
        send(producer, load, history, rate=30)
        print(f"Produced {len(load)} in {monotonic()-start:.2f}s")
        while monotonic() - start < 180:
            if not stream.isActive:
                raise RuntimeError(stream.exception())
            batches = [p for p in stream.recentProgress if p["numInputRows"]]
            if sum(p["numInputRows"] for p in batches) >= len(load):
                break
            sleep(0.25)
        else:
            raise TimeoutError(stream.status)
        elapsed = monotonic() - start
        assert (V2 / "checkpoint/commits" / str(batches[-1]["batchId"])).exists()
        print("Committed batches", [(p["batchId"], p["numInputRows"]) for p in batches])
    finally:
        stream.stop()
    expected.update((r["tx_id"], r) for r in load)
    verify(spark, session, expected, history)
    for table in [R, T, Q]:
        snapshots = spark.table(table + ".snapshots").count()
        files = spark.sql(f"SELECT count(*), sum(file_size_in_bytes) FROM {table}.files").first()
        print(table, "snapshots", snapshots, "files", files[0], "bytes", files[1])
    print(f"Combined throughput: {len(load)}/{elapsed:.2f}s = {len(load)/elapsed:.2f} tx/s")
    assert len(load) / elapsed >= 20


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    ROOT.mkdir(parents=True)
    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    print("Run", RUN, "topic and Cassandra keyspace", TOPIC, "root", ROOT)
    spark = create_spark("PayTanja-Bronze-Integration")
    spark.sparkContext.setLogLevel("ERROR")
    cluster = CONFIG.connect_cluster()
    try:
        session = cluster.connect()
        schema = Path(__file__).resolve().parents[1] / "cassandra/schema.cql"
        ddl = "\n".join(line for line in schema.read_text().splitlines()
                        if not line.startswith(("--", "CONSISTENCY")))
        for statement in ddl.replace("paytanja", TOPIC).split(";"):
            if statement.strip():
                session.execute(statement)
        exercise(spark, session)
    finally:
        cluster.shutdown()
        spark.stop()


if __name__ == "__main__":
    main()
