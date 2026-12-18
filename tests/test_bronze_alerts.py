"""Fast tests for alert ingestion; no Spark, Kafka or Cassandra service."""
import json
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from batch import bronze_alerts as alerts
from streaming.fraud_rules import create_alert


def fixture(rule="rafale"):
    tx = dict(tx_id=str(uuid4()), carte_id="CARD_0001", commercant_id="M",
              timestamp="2026-01-01T00:00:00.000001Z", ville="Tanger", montant=10.01)
    return create_alert(tx, rule, 0.8, {"example": 1})


def record(offset, obj, key=None):
    return SimpleNamespace(topic="alertes", partition=0, offset=offset,
                           key=obj["alert_id"].encode() if key is None else key,
                           value=json.dumps(obj).encode(), kafka_timestamp=None,
                           timestampType=0)


def parse(obj, key=None):
    r = record(0, obj, key)
    return alerts.parse_alert(r.key, r.value)


@pytest.mark.parametrize("rule", sorted(alerts.RULES))
def test_actual_detector_output(rule):
    obj = fixture(rule)
    row = parse(obj)
    assert row[:11] == (obj["alert_id"], obj["tx_id"], obj["carte_id"],
                        obj["commercant_id"], obj["timestamp"], obj["detected_at"],
                        "Tanger", 10.01, rule, 0.8, '{"example":1}')
    assert row[11].microsecond == 1


@pytest.mark.parametrize("updates", [
    {"score": -0.1}, {"score": 1.01}, {"score": True}, {"score": float("nan")},
    {"montant": 0}, {"montant": float("inf")}, {"regle": "unknown"},
    {"tx_id": "not-uuid"}, {"alert_id": "wrong"}, {"details": []},
    {"details": {"x": float("nan")}}, {"detected_at": "bad-date"},
    {"timestamp": "2026-01-01T00:00:00"}, {"carte_id": ""},
])
def test_invalid_fields(updates):
    with pytest.raises(ValueError):
        parse(dict(fixture(), **updates))


def test_key_and_malformed_bytes():
    obj = fixture()
    with pytest.raises(ValueError, match="mismatch"):
        parse(obj, b"wrong")
    with pytest.raises(ValueError):
        alerts.parse_alert(b"k", b"{malformed")
    with pytest.raises(ValueError):
        alerts.parse_alert(b"k", b"\xff")


def test_different_detection_time_is_replay():
    first = fixture()
    replay = dict(first, detected_at="2026-12-01T00:00:00Z")
    assert parse(first)[-1] == parse(replay)[-1]
    accepted, rejected = alerts.classify([record(5, replay), record(1, first)], lambda _: {})
    assert len(accepted) == 1 and not rejected
    assert accepted[first["alert_id"]][1] == ("alertes", 0, 1)


def test_conflict_and_multiple_rules():
    first = fixture()
    another = create_alert(first, "montant_anormal", 1, {})
    conflict = dict(first, score=0.1)
    accepted, rejected = alerts.classify(
        [record(0, first), record(1, another), record(2, conflict)], lambda _: {})
    assert set(accepted) == {first["alert_id"], another["alert_id"]}
    assert rejected == {("alertes", 0, 2): "conflicting alert_id"}


def test_against_existing_iceberg():
    first = fixture()
    conflict = dict(first, details={"changed": True})
    accepted, rejected = alerts.classify([record(0, conflict), record(1, first)],
        lambda _: {first["alert_id"]: parse(first)[-1]})
    assert accepted[first["alert_id"]][1] == ("alertes", 0, 1)
    assert rejected == {("alertes", 0, 0): "conflicting alert_id"}


def test_bound_checkpoint_rejects_changed_source_or_destination(tmp_path, monkeypatch):
    root = tmp_path / "alerts"
    monkeypatch.setenv("PAYTANJA_WAREHOUSE", str(tmp_path / "warehouse"))
    monkeypatch.setattr(alerts, "inspect_source", lambda *_: ("source-a", {"0": (0, 3)}))
    assert alerts.bind_source(root, "alertes", "localhost") == "source-a"
    assert alerts.bind_source(root, "alertes", "localhost") == "source-a"
    monkeypatch.setenv("PAYTANJA_WAREHOUSE", str(tmp_path / "another"))
    with pytest.raises(ValueError, match="warehouse changed"):
        alerts.bind_source(root, "alertes", "localhost")
    monkeypatch.setenv("PAYTANJA_WAREHOUSE", str(tmp_path / "warehouse"))
    monkeypatch.setattr(alerts, "inspect_source", lambda *_: ("source-b", {"0": (0, 3)}))
    with pytest.raises(ValueError, match="source or warehouse"):
        alerts.bind_source(root, "alertes", "localhost")


def test_unbound_checkpoint_fails(tmp_path, monkeypatch):
    (tmp_path / "checkpoint").mkdir()
    monkeypatch.setattr(alerts, "inspect_source", lambda *_: ("source", {"0": (0, 3)}))
    with pytest.raises(ValueError, match="Unbound checkpoint"):
        alerts.bind_source(tmp_path, "alertes", "localhost")


def test_write_failure_propagates_and_preserves_raw(monkeypatch):
    obj = fixture()
    r = record(0, obj)
    batch = Mock()
    batch.collect.return_value = [r]
    monkeypatch.setattr(alerts, "existing_fingerprints", lambda *_: {})
    merge = Mock(side_effect=[None, None, RuntimeError("MERGE failure")])
    monkeypatch.setattr(alerts, "_merge", merge)
    with pytest.raises(RuntimeError, match="MERGE failure"):
        alerts.store_batch(batch, 0, source="s")
    assert [c.args[1] for c in merge.call_args_list] == [
        "raw_alertes", "quarantine_alertes", "alertes"]
    assert merge.call_args_list[0].args[2][0][-2] == r.value
