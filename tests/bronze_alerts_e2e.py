"""Opt-in Kafka/Iceberg test using isolated topic, warehouse and checkpoint."""
import json
import os
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.errors import StreamingQueryException

from batch import bronze_alerts as alerts
from batch.spark_session import create_spark
from producer.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_PRODUCER_CONFIG
from streaming.fraud_rules import create_alert

RUN = uuid4().hex[:12]
TOPIC = f"test_alerts_{RUN}"
ROOT = Path.home() / "paytanja_data" / "alert_tests" / RUN
CHECKPOINT_ROOT = ROOT / "alerts"
TABLE = alerts.TABLE
RAW = alerts.NS + ".raw_alertes"
QUARANTINE = alerts.NS + ".quarantine_alertes"


def send(producer, records, history):
    errors = []
    for item in records:
        key, value = ((item["alert_id"].encode(), json.dumps(item).encode())
                      if isinstance(item, dict) else item)

        def callback(error, msg, data=(key, value)):
            if error:
                errors.append(error)
            else:
                history[msg.partition(), msg.offset()] = data

        producer.produce(TOPIC, key=key, value=value, on_delivery=callback)
        producer.poll(0)
    pending = producer.flush(30)
    assert not pending and not errors, (pending, errors)


def drain(spark, expected_failure=False):
    query = alerts.start_alerts(spark, root=CHECKPOINT_ROOT, topic=TOPIC)
    try:
        try:
            done = query.awaitTermination(180)
        except StreamingQueryException as exc:
            if not expected_failure or "injected after alert MERGE" not in str(exc):
                raise
            assert not (CHECKPOINT_ROOT / "checkpoint/commits/0").exists()
            print("PASS failure before checkpoint completion")
        else:
            assert done and not expected_failure, query.status
        return query.id
    finally:
        if query.isActive:
            query.stop()


def verify(spark, expected, history, reasons):
    for table in (TABLE, RAW, QUARANTINE):
        spark.catalog.refreshTable(table)
    rows = spark.table(TABLE).collect()
    assert len(rows) == len(expected)
    assert {row.alert_id for row in rows} == set(expected)
    for row in rows:
        obj = expected[row.alert_id]
        for field, value in obj.items():
            actual = json.loads(row.details) if field == "details" else row[field]
            assert actual == value, field
        assert json.loads(row.payload) == obj
    raw = spark.table(RAW).collect()
    assert len(raw) == len(history)
    assert {(r.kafka_partition, r.kafka_offset): (bytes(r.kafka_key), bytes(r.payload))
            for r in raw} == history
    assert len({r.source_id for r in raw}) == 1
    assert all(r.topic == TOPIC and r.kafka_timestamp is not None for r in raw)
    rejected = spark.table(QUARANTINE).collect()
    assert len(rejected) == len(reasons)
    assert sorted("malformed JSON" if bytes(r.payload) == b"{broken" else r.reason
                  for r in rejected) == sorted(reasons)
    for r in rejected:
        assert (bytes(r.kafka_key), bytes(r.payload)) == history[r.kafka_partition, r.kafka_offset]
    print(f"PASS reconcile alerts={len(rows)} raw={len(raw)} rejects={len(rejected)}")


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    ROOT.mkdir(parents=True)
    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=3,
                                 config={"min.insync.replicas": "2"})])[TOPIC].result(45)
    producer = Producer(KAFKA_PRODUCER_CONFIG)
    history = {}
    tx = dict(tx_id=str(uuid4()), carte_id="TEST_CARD", commercant_id="M",
              timestamp="2026-01-01T00:00:00.000001Z", montant=1500.0, ville="Tanger")
    originals = [create_alert(tx, rule, 0.8, {"rule": rule}) for rule in sorted(alerts.RULES)]
    first = originals[0]
    replay = dict(first, detected_at="2026-12-31T00:00:00Z")
    # Same key/partition, first occurrence precedes its replay.
    conflict = dict(first, score=0.2)
    send(producer, [*originals, replay, conflict, (b"bad", b"{broken")], history)
    expected = {obj["alert_id"]: obj for obj in originals}
    spark = create_spark("PayTanja-Bronze-Alerts-Integration")
    print("Run", RUN, "topic", TOPIC, "root", ROOT, flush=True)
    try:
        original_merge = alerts._merge

        def fail_after_merge(context, name, rows, keys):
            original_merge(context, name, rows, keys)
            if name == "alertes":
                raise RuntimeError("injected after alert MERGE")

        with patch.object(alerts, "_merge", fail_after_merge):
            identity = drain(spark, expected_failure=True)
        verify(spark, expected, history, ["conflicting alert_id",
               "malformed JSON"])
        # Retry same offsets, then stop and publish a late alert and another replay.
        assert drain(spark) == identity
        late = create_alert(dict(tx, tx_id=str(uuid4()), timestamp="2020-01-01T00:00:00Z"),
                            "rafale", 1, {"late": True})
        bad_score = dict(late, score=2)
        bad_rule = dict(late, regle="unknown")
        send(producer, [late, replay, bad_score, bad_rule], history)
        assert drain(spark) == identity
        expected[late["alert_id"]] = late
        verify(spark, expected, history, ["conflicting alert_id",
               "malformed JSON",
               "amount or score outside allowed range", "unknown rule"])
        print("PASS same query ID, downtime recovery, late/orphan alerts, all four rules")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
