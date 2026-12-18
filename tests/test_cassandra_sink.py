"""Fast checks with no running brokers, Cassandra or Spark session required."""

from contextlib import closing
from decimal import Decimal
import json
from sqlite3 import connect
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

from cassandra import ConsistencyLevel
import pytest

from streaming.cassandra_sink import write_partition
from streaming.storage import parse_transaction, select_valid, start_storage


def payload(**updates):
    tx = dict(carte_id="A", tx_id="d142913b-6300-4bb4-83f6-036de509d439",
              timestamp="1970-01-01T01:00:00.000001+01:00", montant=1.01,
              devise="MAD", ville="Tanger", latitude=35, longitude=-5,
              commercant_id="M", fraude_injectee=False, type_fraude_injectee=None)
    tx.update(updates)
    return json.dumps(tx).encode()


def test_exact_conversion():
    value = payload().replace(b"1.01", b"12345678901234567890.01")
    row, _ = parse_transaction(b"A", value)
    assert row[1] == 1
    assert isinstance(row[2], UUID)
    assert row[4] == Decimal("12345678901234567890.01")


@pytest.mark.parametrize("value", [
    None, b"not json", b"[]", b"\xff", payload(carte_id="B"), payload(tx_id="x"),
    payload(montant=True), payload(montant=-1), payload(montant=float("inf")),
    payload(latitude=91), payload(longitude=-181), payload(devise="EUR"),
    payload(ville=" "), payload(commercant_id=None), payload(fraude_injectee=True),
    payload(timestamp="2026-01-01T00:00:00"), payload(timestamp="2026-01-01T00:00:00.1234567Z"),
])
def test_rejects_invalid_fields(value):
    with pytest.raises(ValueError):
        parse_transaction(b"A", value)


def test_index_replay_and_quarantine(tmp_path):
    path = tmp_path / "audit.sqlite3"

    def record(offset, value):
        return SimpleNamespace(topic="t", partition=1, offset=offset, key=b"A", value=value)

    records = [record(0, payload()), record(1, payload()), record(2, payload(montant=2)),
               record(3, b"broken")]
    rows = select_valid(list(reversed(records)), path)
    assert len(rows) == 1 and rows[0][4] == Decimal("1.01")
    assert select_valid(records, path) == rows
    assert not select_valid([record(4, payload(timestamp="2026-01-01T00:00:00Z"))], path)
    labeled = payload(montant=-1, fraude_injectee=True, type_fraude_injectee="rafale")
    assert not select_valid([record(5, labeled)], path)
    with closing(connect(path)) as db:
        assert db.execute("SELECT count(*) FROM quarantine").fetchone() == (4,)
        assert db.execute(
            "SELECT topic, partition, key, value FROM quarantine WHERE offset=5"
        ).fetchone() == ("t", 1, b"A", labeled)
        assert db.execute("SELECT value FROM quarantine WHERE offset=3").fetchone() == (b"broken",)


def test_missing_index_prevents_restart(tmp_path):
    (tmp_path / "checkpoint" / "commits").mkdir(parents=True)
    with pytest.raises(RuntimeError, match="identity index"):
        start_storage(None, root=tmp_path, topic="t", config=None)


def test_empty_partition_opens_nothing():
    config = Mock()
    write_partition([], config)
    config.connect_cluster.assert_not_called()


def test_write_failure_propagates_and_closes():
    config = Mock()
    cluster = config.connect_cluster.return_value
    session = cluster.connect.return_value
    session.execute.side_effect = [None, TimeoutError("write failed")]
    with pytest.raises(TimeoutError, match="write failed"):
        write_partition([(1,), (2,), (3,)], config)
    config.connect_cluster.assert_called_once()
    session.prepare.assert_called_once()
    assert session.prepare.return_value.consistency_level == ConsistencyLevel.LOCAL_ONE
    assert session.execute.call_count == 2
    session.shutdown.assert_called_once()
    cluster.shutdown.assert_called_once()


def test_failed_connect_closes_cluster():
    config = Mock()
    cluster = config.connect_cluster.return_value
    cluster.connect.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        write_partition([(1,)], config)
    cluster.shutdown.assert_called_once()
