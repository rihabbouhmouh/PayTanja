"""Fast tests without Spark or external services."""
from unittest.mock import Mock

import pytest

from batch import evaluation as ev
from batch.data_quality import DataQualityError


def test_metrics():
    m = ev.metrics(2, 3, 7, 1)
    assert m["support"] == 3 and m["predicted_positive"] == 5
    assert m["precision"] == 0.4 and m["recall"] == 2 / 3
    assert m["f1"] == 0.5


@pytest.mark.parametrize("counts, expected", [
    ((0, 0, 5, 0), (None, None, None)),
    ((0, 0, 5, 2), (None, 0.0, 0.0)),
    ((0, 3, 5, 0), (0.0, None, 0.0)),
    ((2, 0, 5, 0), (1.0, 1.0, 1.0)),
])
def test_zero_and_perfect_metrics(counts, expected):
    m = ev.metrics(*counts)
    assert (m["precision"], m["recall"], m["f1"]) == expected


@pytest.mark.parametrize("counts", [(-1, 0, 0, 0), (1.5, 0, 0, 0), (True, 0, 0, 0)])
def test_invalid_counts(counts):
    with pytest.raises(ValueError):
        ev.metrics(*counts)


def test_quality_failure_blocks_evaluation(monkeypatch):
    spark = Mock()
    monkeypatch.setattr(ev, "validate_silver", Mock(side_effect=DataQualityError({"passed": False})))
    with pytest.raises(DataQualityError):
        ev.run_evaluation(spark)
    spark.sql.assert_not_called()


def test_snapshot_and_report(monkeypatch, capsys):
    spark = Mock()
    monkeypatch.setattr(ev, "validate_silver", lambda _: {"snapshot_id": 123, "row_count": 2})
    m = ev.metrics(0, 0, 2, 0)
    aggregate = Mock(side_effect=lambda _: dict(transactions=2, first_day="2026-12-18",
          last_day="2026-12-18", rules={r: m for r in ev.RULES}) | {"global": m})
    monkeypatch.setattr(ev, "evaluate_frame", aggregate)
    report = ev.run_evaluation(spark)
    spark.sql.assert_called_once_with(f"SELECT * FROM {ev.TABLE} VERSION AS OF 123")
    aggregate.assert_called_once_with(spark.sql.return_value)
    assert report["status"] == "provisional" and report["source_snapshot_id"] == 123
    assert len(report["critical_analysis"]) == 10
    assert "provisoires" in report["critical_analysis"][8]
    ev.print_report(report)
    assert "N/A" in capsys.readouterr().out
    report = ev.run_evaluation(spark, reconciled=True)
    assert report["status"] == "reconciled_declared"
    assert "opérateur" in report["critical_analysis"][8]


def test_population_mismatch(monkeypatch):
    monkeypatch.setattr(ev, "validate_silver", lambda _: {"snapshot_id": 123, "row_count": 2})
    monkeypatch.setattr(ev, "evaluate_frame", lambda _: {"transactions": 1})
    with pytest.raises(RuntimeError, match="population"):
        ev.run_evaluation(Mock())
