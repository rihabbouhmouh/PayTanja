"""Bounded, read-only view of Kafka alerts; no Spark or persistent commits."""
from collections import Counter, OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from uuid import uuid4

from batch.bronze_alerts import RULES, parse_alert

RULE_LABELS = {
    "montant_anormal": "Montant anormal",
    "rafale": "Rafale",
    "voyage_impossible": "Voyage impossible",
    "commercant_risque": "Commerçant à risque",
}
assert set(RULE_LABELS) == RULES


@dataclass(frozen=True)
class Alert:
    alert_id: str
    tx_id: str
    carte_id: str
    ville: str
    regle: str
    montant: float
    score: float
    event_time: datetime
    detection_time: datetime

    @property
    def latency_ms(self):
        delta = (self.detection_time - self.event_time).total_seconds() * 1000
        return delta if delta >= 0 else None


@dataclass
class LiveState:
    capacity: int = 2000
    offsets: dict = field(default_factory=dict)
    alerts: OrderedDict = field(default_factory=OrderedDict)
    invalid: int = 0
    duplicates: int = 0
    conflicts: int = 0
    evicted: int = 0
    discontinuities: int = 0
    last_poll: datetime | None = None

    def __post_init__(self):
        if self.capacity < 1:
            raise ValueError("capacity must be positive")

    def accept(self, key, value):
        try:
            row = parse_alert(key, value)
        except (ValueError, TypeError, OverflowError, RecursionError):
            self.invalid += 1
            return
        alert = Alert(row[0], row[1], row[2], row[6], row[8], row[7], row[9], row[11], row[12])
        fingerprint = row[-1]
        if alert.alert_id in self.alerts:
            if self.alerts[alert.alert_id][1] == fingerprint:
                self.duplicates += 1
            else:
                self.conflicts += 1
            return
        self.alerts[alert.alert_id] = (alert, fingerprint)
        if len(self.alerts) > self.capacity:
            self.alerts.popitem(last=False)
            self.evicted += 1

    def rows(self):
        return sorted((a for a, _ in self.alerts.values()),
                      key=lambda a: (a.detection_time, a.alert_id), reverse=True)


def start_offset(low, high, previous, tail):
    """Return next offset and whether retained history was discontinuous."""
    if previous is None:
        return max(low, high - tail), False
    if previous < low:
        return low, True
    if previous > high:
        return max(low, high - tail), True
    return previous, False


def consumer_config(brokers):
    return {
        "bootstrap.servers": brokers,
        "group.id": "paytanja-dashboard-" + uuid4().hex,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "auto.offset.reset": "error",
        "socket.timeout.ms": 3000,
    }


def poll_alerts(state, brokers, topic, *, tail=100, limit=500):
    """Read recent offsets initially, then continue from session-local cursors.

    A short-lived consumer is closed after every refresh, including failures.
    No subscribe, commit, topic creation, Kafka writes or checkpoint access.
    """
    from confluent_kafka import Consumer, TopicPartition

    if tail < 1 or limit < 1:
        raise ValueError("tail and limit must be positive")
    consumer = Consumer(consumer_config(brokers))
    try:
        metadata = consumer.list_topics(timeout=2)
        info = metadata.topics.get(topic)
        if info is None or info.error is not None or not info.partitions:
            raise RuntimeError(f"Topic {topic} indisponible")
        assignments = []
        for partition, part in sorted(info.partitions.items()):
            if part.error is not None:
                raise RuntimeError(f"Partition {partition} indisponible")
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=2)
            start, discontinuity = start_offset(low, high, state.offsets.get(partition), tail)
            state.discontinuities += int(discontinuity)
            state.offsets[partition] = start
            assignments.append(TopicPartition(topic, partition, start))
        consumer.assign(assignments)
        for msg in consumer.consume(num_messages=limit, timeout=1.0):
            if msg.error():
                raise RuntimeError(str(msg.error()))
            partition = msg.partition()
            # Advance even for malformed payloads; they must not block the view.
            state.accept(msg.key(), msg.value())
            state.offsets[partition] = msg.offset() + 1
        state.last_poll = datetime.now(timezone.utc)
    finally:
        consumer.close()


def summarize(rows):
    latencies = sorted(a.latency_ms for a in rows if a.latency_ms is not None)
    # Nearest-rank p95; None when no usable sample.
    from math import ceil
    return {
        "alerts": len(rows),
        "transactions": len({a.tx_id for a in rows}),
        "rules": dict(Counter(a.regle for a in rows)),
        "cities": dict(Counter(a.ville for a in rows)),
        "p95_ms": latencies[ceil(0.95 * len(latencies)) - 1] if latencies else None,
        "latency_samples": len(latencies),
    }


def filter_rows(rows, rules, cities, minimum_score):
    return [a for a in rows if a.regle in rules and a.ville in cities and a.score >= minimum_score]
