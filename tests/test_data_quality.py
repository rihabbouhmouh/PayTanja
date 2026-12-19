"""Fast quality gate contract tests; Spark cases are in data_quality_e2e.py."""
from unittest.mock import Mock, patch

import pytest

from batch import data_quality as dq
from batch.silver import RULE_ORDER


def test_schema_contract_accepts_extra_columns():
    assert dq.schema_errors(dict(dq.REQUIRED_TYPES, extra="string")) == {}


def test_missing_and_changed_types():
    actual = dict(dq.REQUIRED_TYPES)
    del actual["tx_id"]
    actual["montant"] = "double"
    assert dq.schema_errors(actual) == {
        "tx_id": {"expected": "string", "actual": None},
        "montant": {"expected": "decimal(38,18)", "actual": "double"},
    }


def test_all_detector_rules_in_schema_and_checks():
    checks = dq.validity_checks()
    for rule in RULE_ORDER:
        assert dq.REQUIRED_TYPES[f"alerte_{rule}"] == "boolean"
        assert dq.REQUIRED_TYPES[f"score_{rule}"] == "double"
        assert f"score_{rule}" in checks
        assert f"alerte_{rule}" in checks["alert_count"]


def test_failed_report_raises_and_carries_diagnostics():
    report = {"passed": False, "snapshot_id": 123, "violations": {"amount": 1}}
    with pytest.raises(dq.DataQualityError, match="amount") as error:
        dq.require_quality(report)
    assert error.value.report == report


def test_passed_report_keeps_snapshot_id():
    report = {"passed": True, "snapshot_id": 123}
    assert dq.require_quality(report) is report


def test_validate_uses_pinned_frame_and_fails_closed(capsys):
    spark, frame = Mock(), Mock()
    report = {"passed": False, "snapshot_id": 123, "violations": {"duplicate_tx_id": 1}}
    with patch.object(dq, "read_snapshot", return_value=(frame, 123)) as read, \
         patch.object(dq, "assess", return_value=report) as assess:
        with pytest.raises(dq.DataQualityError):
            dq.validate_silver(spark)
    read.assert_called_once_with(spark, dq.TABLE)
    assess.assert_called_once_with(frame, 123)
    assert "DATA_QUALITY" in capsys.readouterr().out


def test_missing_silver_is_not_silently_accepted():
    with patch.object(dq, "read_snapshot", side_effect=RuntimeError("missing table")):
        with pytest.raises(RuntimeError, match="missing table"):
            dq.validate_silver(Mock())
