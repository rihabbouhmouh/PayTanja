"""Read-only dashboard integration against the real Kafka cluster.

Creates and deletes only a fresh, isolated test topic, never 'alertes'.
"""
import json
import time
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from dashboard.live import LiveState, poll_alerts, summarize
from producer.config import KAFKA_BOOTSTRAP_SERVERS as BROKERS
from test_dashboard import fixture


def publish(producer, topic, alerts):
    delivery_errors = []
    def delivered(error, _):
        if error is not None:
            delivery_errors.append(str(error))
    for alert in alerts:
        key = alert["alert_id"].encode() if alert else b"bad"
        value = json.dumps(alert).encode() if alert else b"invalid"
        producer.produce(topic, key=key, value=value, on_delivery=delivered)
    if producer.flush(15) or delivery_errors:
        raise RuntimeError(f"Test message delivery failed: {delivery_errors}")


def wait_for(state, topic, condition):
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        poll_alerts(state, BROKERS, topic)
        if condition():
            return
    raise AssertionError(f"Timed out: {summarize(state.rows())}")


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    topic = "test_dashboard_" + uuid4().hex[:12]
    admin = AdminClient({"bootstrap.servers": BROKERS})
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=3)])[topic].result(20)
    print("Isolated test topic:", topic, flush=True)
    try:
        producer = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True})
        a = fixture()
        b = fixture("montant_anormal", a["tx_id"], score=1.0)
        publish(producer, topic, [a, a, b, None])
        first = LiveState()
        wait_for(first, topic, lambda: len(first.rows()) == 2 and first.invalid == 1 and first.duplicates == 1)
        assert summarize(first.rows())["transactions"] == 1
        print("PASS Kafka tail, duplicate alert and malformed payload")
        second = LiveState()
        wait_for(second, topic, lambda: len(second.rows()) == 2)
        assert {a.alert_id for a in first.rows()} == {a.alert_id for a in second.rows()}
        print("PASS independent dashboard sessions")
        c = fixture("voyage_impossible", city="Rabat")
        publish(producer, topic, [c])
        wait_for(first, topic, lambda: len(first.rows()) == 3)
        wait_for(second, topic, lambda: len(second.rows()) == 3)
        assert first.duplicates == 1 and first.invalid == 1
        assert summarize(first.rows())["transactions"] == 2
        print("PASS new alerts received without replaying old offsets")
        print("PASS dashboard Kafka integration complete")
    finally:
        admin.delete_topics([topic])[topic].result(20)
        print("Deleted isolated test topic:", topic)


if __name__ == "__main__":
    main()
