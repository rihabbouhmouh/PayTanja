"""Bronze boundary tests. Run locally in the Spark environment, no running services."""

import json
from types import SimpleNamespace

import pytest

from batch import bronze
from streaming.cassandra_sink import CassandraConfig
from streaming.storage import classify, parse_transaction, start_storage


def event(offset, amount="10.01"):
    data = dict(carte_id="A", commercant_id="M", ville="Tanger", devise="MAD",
                tx_id="51f5c8d6-46dc-4df5-a7b5-39f16ff2e6fb", montant="AMOUNT",
                latitude=0, longitude=0, timestamp="2026-01-01T00:00:00.000001Z",
                fraude_injectee=False, type_fraude_injectee=None)
    value = json.dumps(data).replace('"AMOUNT"', amount).encode()
    return SimpleNamespace(topic="test", partition=0, offset=offset, key=b"A", value=value)


def test_persisted_bronze_wins_with_empty_sqlite(tmp_path, monkeypatch):
    original = event(1)
    row, digest = parse_transaction(original.key, original.value)
    tx_id = str(row[2])
    monkeypatch.setattr(bronze, "known_identities", lambda spark, ids: {tx_id: digest})
    rows, rejects = classify([event(0, "99"), original, event(2, "10.010")],
                             tmp_path / "audit.sqlite3", object())
    assert list(rows) == [tx_id] and rows[tx_id][2].offset == 1
    assert rejects == {("test", 0, 0): "conflicting tx_id"}


@pytest.mark.parametrize("amount", ["1e-19", "1e20"])
def test_no_implicit_decimal_rounding(tmp_path, monkeypatch, amount):
    monkeypatch.setattr(bronze, "known_identities", lambda spark, ids: {})
    rows, rejects = classify([event(0, amount)], tmp_path / "audit.sqlite3", object())
    assert not rows
    assert "DECIMAL" in rejects["test", 0, 0]


def test_storage_modes_and_topic_recreation(tmp_path, monkeypatch):
    database = tmp_path / "audit.sqlite3"
    monkeypatch.setenv("PAYTANJA_WAREHOUSE", str(tmp_path / "warehouse"))
    config = CassandraConfig()
    args = (tmp_path, database, "test", "localhost", config)
    monkeypatch.setattr(bronze, "inspect_source", lambda *_: ("first", {"0": (0, 2)}))
    assert bronze.prepare_root(*args) == "first"
    with pytest.raises(ValueError, match="Cassandra-only mode"):
        start_storage(None, root=tmp_path, topic="test", config=config)
    monkeypatch.setattr(bronze, "inspect_source", lambda *_: ("second", {"0": (0, 2)}))
    with pytest.raises(ValueError, match="Source or destination"):
        bronze.prepare_root(*args)


def test_v1_checkpoint_cannot_be_reused(tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "inspect_source", lambda *_: ("first", {"0": (0, 2)}))
    (tmp_path / "checkpoint").mkdir()
    with pytest.raises(ValueError, match="Cassandra-only checkpoint"):
        bronze.prepare_root(tmp_path, tmp_path / "audit.sqlite3", "test", "", CassandraConfig())
