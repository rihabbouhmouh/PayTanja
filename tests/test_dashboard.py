"""Dashboard logic tests; no Spark, Streamlit or running Kafka required."""
import json
from types import SimpleNamespace
import sys
from unittest.mock import Mock
from uuid import uuid4

import pytest

from dashboard.live import LiveState, consumer_config, filter_rows, poll_alerts, start_offset, summarize
from streaming.fraud_rules import create_alert


def fixture(rule="rafale", tx_id=None, score=0.0, city="Tanger"):
    tx = dict(tx_id=tx_id or str(uuid4()), carte_id="CARD_0001", commercant_id="M",
              timestamp="2026-01-01T00:00:00Z", ville=city, montant=10.0)
    alert = create_alert(tx, rule, score, {})
    alert["detected_at"] = "2026-01-01T00:00:01Z"
    return alert


def add(state, alert):
    state.accept(alert["alert_id"].encode(), json.dumps(alert).encode())


def test_replay_conflict_and_bounds():
    state = LiveState(capacity=2)
    a = fixture()
    add(state, a)
    add(state, dict(a, detected_at="2026-01-01T00:00:02Z"))
    add(state, dict(a, montant=12.0))
    state.accept(b"bad", b"not-json")
    assert (state.duplicates, state.conflicts, state.invalid) == (1, 1, 1)
    assert state.rows()[0].montant == 10
    add(state, fixture())
    add(state, fixture())
    assert len(state.rows()) == 2 and state.evicted == 1
    assert a["alert_id"] not in state.alerts


def test_metrics_multiple_rules_and_zero_score():
    state = LiveState()
    tx = str(uuid4())
    add(state, fixture(tx_id=tx))
    add(state, fixture("montant_anormal", tx, score=0.9))
    add(state, fixture("voyage_impossible", city="Rabat"))
    add(state, dict(fixture("commercant_risque"), detected_at="2025-01-01T00:00:00Z"))
    m = summarize(state.rows())
    assert m == {"alerts": 4, "transactions": 3,
                 "rules": {r: 1 for r in ("rafale", "montant_anormal", "voyage_impossible", "commercant_risque")},
                 "cities": {"Tanger": 3, "Rabat": 1}, "p95_ms": 1000.0, "latency_samples": 3}
    assert len(filter_rows(state.rows(), ["rafale"], ["Tanger"], 0.0)) == 1
    assert not filter_rows(state.rows(), ["rafale"], ["Tanger"], 0.1)
    assert summarize([])["p95_ms"] is None


@pytest.mark.parametrize("low,high,previous,expected", [
    (10, 300, None, (200, False)), (10, 30, None, (10, False)),
    (10, 30, 20, (20, False)), (10, 30, 5, (10, True)),
    (10, 30, 40, (10, True)), (10, 30, 30, (30, False)),
])
def test_offsets(low, high, previous, expected):
    assert start_offset(low, high, previous, 100) == expected


def test_consumer_is_read_only():
    a, b = consumer_config("localhost"), consumer_config("localhost")
    assert a["group.id"] != b["group.id"]
    assert a["enable.auto.commit"] is a["enable.auto.offset.store"] is a["allow.auto.create.topics"] is False
    assert a["auto.offset.reset"] == "error"


def fake_client(monkeypatch):
    client = Mock()
    part = SimpleNamespace(error=None)
    client.list_topics.return_value = SimpleNamespace(topics={"alertes": SimpleNamespace(error=None, partitions={0: part})})
    client.get_watermark_offsets.return_value = (0, 200)
    factory = Mock(return_value=client)
    def tp(topic, partition, offset=None):
        return (topic, partition, offset)
    monkeypatch.setitem(sys.modules, "confluent_kafka", SimpleNamespace(Consumer=factory, TopicPartition=tp))
    return client


def message(offset, alert=None):
    msg = Mock()
    msg.error.return_value = None
    msg.offset.return_value = offset
    msg.partition.return_value = 0
    msg.key.return_value = alert["alert_id"].encode() if alert else b"bad"
    msg.value.return_value = json.dumps(alert).encode() if alert else b"bad"
    return msg


def test_poll_progress_and_close(monkeypatch):
    state = LiveState()
    client = fake_client(monkeypatch)
    client.consume.return_value = [message(100, fixture()), message(101)]
    poll_alerts(state, "localhost", "alertes")
    client.assign.assert_called_once_with([("alertes", 0, 100)])
    assert state.offsets == {0: 102}
    assert state.invalid == 1 and len(state.rows()) == 1 and state.last_poll
    client.consume.return_value = []
    poll_alerts(state, "localhost", "alertes")
    client.assign.assert_called_with([("alertes", 0, 102)])
    assert client.close.call_count == 2
    client.commit.assert_not_called()
    client.subscribe.assert_not_called()


def test_unavailable_topic_closes(monkeypatch):
    client = fake_client(monkeypatch)
    client.list_topics.return_value = SimpleNamespace(topics={})
    state = LiveState()
    with pytest.raises(RuntimeError, match="indisponible"):
        poll_alerts(state, "localhost", "alertes")
    assert state.last_poll is None
    client.close.assert_called_once()


def test_poll_error_closes_and_preserves_progress(monkeypatch):
    client = fake_client(monkeypatch)
    broken = Mock()
    broken.error.return_value = "broker error"
    client.consume.return_value = [message(100, fixture()), broken]
    state = LiveState()
    with pytest.raises(RuntimeError, match="broker error"):
        poll_alerts(state, "localhost", "alertes")
    assert state.offsets == {0: 101}
    assert len(state.rows()) == 1
    client.close.assert_called_once()
