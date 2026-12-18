"""Opt-in: PYTHONPATH=. python tests/storage_e2e.py. Keeps fixtures and checkpoints."""

from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from time import monotonic, sleep
from uuid import UUID, uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession
from pyspark.errors import StreamingQueryException

from producer.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_PRODUCER_CONFIG
from streaming.cassandra_sink import CassandraConfig
from streaming.storage import start_storage

RUN = uuid4().hex[:12]
TOPIC = "test_storage_" + RUN
ROOT = Path.home() / "paytanja_data" / "storage_tests" / RUN
A, B = ("TEST_" + RUN + suffix for suffix in ("_A", "_B"))
CONFIG = CassandraConfig.from_env()
BASE = 1767225600000000


def fixture(i, card=A):
    return dict(carte_id=card, tx_id=str(UUID(int=(int(RUN, 16) << 64) + i)),
                timestamp=f"2026-01-01T00:00:00.{min(i, 24):06d}Z",
                commercant_id="TEST", montant=10.01, devise="MAD", ville="Tanger",
                latitude=35.75, longitude=-5.8, fraude_injectee=False,
                type_fraude_injectee=None)


def publish(producer, messages, rate=None):
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)

    started = monotonic()
    for i, msg in enumerate(messages):
        if rate:
            sleep(max(0, started + i / rate - monotonic()))
        producer.produce(TOPIC, key=msg["carte_id"], value=json.dumps(msg),
                         on_delivery=delivered)
        producer.poll(0)
    pending = producer.flush(30)
    assert not pending and not errors, (pending, errors)


def wait_for(query, expected, timeout=150):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if not query.isActive:
            raise RuntimeError(query.exception())
        progress = [p for p in query.recentProgress if p["numInputRows"]]
        count = sum(p["numInputRows"] for p in progress)
        if count >= expected:
            assert count == expected, (count, expected)
            batch = progress[-1]["batchId"]
            assert (ROOT / "checkpoint" / "commits" / str(batch)).exists()
            print(f"Committed {count} Kafka records in {len(progress)} batches through {batch}")
            return
        sleep(0.25)
    raise TimeoutError(query.status)


def read(session, card, limit=""):
    return [(r.tx_id, r.event_time_us, r.montant) for r in session.execute(
        "SELECT tx_id,event_time_us,montant FROM paytanja.transactions_by_card "
        "WHERE carte_id=%s " + limit, [card])]


def expected(rows):
    return sorted([(UUID(r["tx_id"]), BASE + int(r["timestamp"][20:26]),
                    Decimal(str(r["montant"]))) for r in rows], key=lambda x: (-x[1], x[0]))


def exercise(spark, session):
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    topic = NewTopic(TOPIC, num_partitions=6, replication_factor=3,
                     config={"min.insync.replicas": "2"})
    admin.create_topics([topic])[TOPIC].result(45)
    producer = Producer(KAFKA_PRODUCER_CONFIG)
    rows = [fixture(i) for i in range(1, 26)]
    other = fixture(26, B)
    publish(producer, rows + [other, rows[-1], dict(rows[0], montant=-1)])
    # Deliberately fail the first write. Never advance past unconfirmed data.
    bad = start_storage(spark, root=ROOT, topic=TOPIC, config=replace(CONFIG, port=1))
    try:
        try:
            bad.awaitTermination(90)
        except StreamingQueryException as exc:
            assert "NoHostAvailable" in str(exc), str(exc)
        else:
            raise AssertionError("wrong port did not fail the query")
        assert not (ROOT / "checkpoint/commits/0").exists()
        assert not read(session, A)
        print("PASS expected connection failure propagated, batch 0 uncommitted")
    finally:
        if bad.isActive:
            bad.stop()

    query = start_storage(spark, root=ROOT, topic=TOPIC, config=CONFIG)
    try:
        wait_for(query, 28)
        assert read(session, A) == expected(rows)
        assert read(session, A, "LIMIT 20") == expected(rows)[:20]
        assert read(session, B) == expected([other])
        print("PASS failure recovery, isolation, latest 20, decimals, ties and microseconds")
        identity = query.id
    finally:
        query.stop()

    # Replay a committed transaction and send a conflicting card and a late event.
    late = dict(fixture(27), timestamp="2025-12-31T23:59:00.000001Z")
    publish(producer, [rows[0], dict(rows[1], carte_id=B), late])
    query = start_storage(spark, root=ROOT, topic=TOPIC, config=CONFIG)
    try:
        assert query.id == identity
        wait_for(query, 3)
        after = expected(rows) + [(UUID(late["tx_id"]), BASE - 59999999, Decimal("10.01"))]
        assert read(session, A) == after
        assert read(session, B) == expected([other])
        with sqlite3.connect(ROOT / "audit.sqlite3") as db:
            reasons = sorted(r[0] for r in db.execute("SELECT reason FROM quarantine"))
        assert reasons == ["conflicting tx_id", "nonpositive montant"], reasons
        print("PASS same query ID", identity, "downtime recovery, replay, late event, quarantine")

        # Wall clock includes delivery, processing, final commit and backlog drain.
        cards = [f"TEST_{RUN}_LOAD_{i}" for i in range(12)]
        load = [fixture(100 + i, cards[i % len(cards)]) for i in range(1800)]
        start = monotonic()
        publish(producer, load, rate=30)
        print(f"Delivered {len(load)} messages in {monotonic() - start:.2f}s")
        wait_for(query, len(load) + 3)
        elapsed = monotonic() - start
        for card in cards:
            assert read(session, card) == expected([r for r in load if r["carte_id"] == card])
        rate = len(load) / elapsed
        print(f"PASS reconciled {len(load)} IDs in {elapsed:.2f}s = {rate:.2f} tx/s")
        assert rate >= 20
    finally:
        query.stop()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    print("Test topic", TOPIC, "root", ROOT, "cards", A, B)
    spark = (SparkSession.builder.master("local[2]").appName("PayTanja-Storage-Test")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    cluster = CONFIG.connect_cluster()
    try:
        exercise(spark, cluster.connect("paytanja"))
    finally:
        cluster.shutdown()
        spark.stop()
