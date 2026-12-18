"""Fast orchestration checks without a JVM; business transforms use silver_e2e."""
from unittest.mock import Mock, patch

import pytest

from batch import silver


def test_requires_utc_before_reading():
    spark = Mock()
    spark.conf.get.return_value = "Africa/Casablanca"
    with patch.object(silver, "read_snapshot") as read, patch.object(silver, "publish") as publish:
        with pytest.raises(silver.SilverDataError, match="UTC"):
            silver.run_silver(spark)
        read.assert_not_called()
        publish.assert_not_called()


def test_invalid_transform_never_publishes():
    spark = Mock()
    spark.conf.get.return_value = "UTC"
    with patch.object(silver, "read_snapshot", side_effect=[(Mock(), 1), (Mock(), 2)]), \
         patch.object(silver, "transform", side_effect=silver.SilverDataError("conflict")), \
         patch.object(silver, "publish") as publish:
        with pytest.raises(silver.SilverDataError, match="conflict"):
            silver.run_silver(spark)
        publish.assert_not_called()


def test_missing_source_never_publishes():
    spark = Mock()
    spark.conf.get.return_value = "UTC"
    with patch.object(silver, "read_snapshot", side_effect=RuntimeError("missing source")), \
         patch.object(silver, "publish") as publish:
        with pytest.raises(RuntimeError, match="missing source"):
            silver.run_silver(spark)
        publish.assert_not_called()


def test_empty_snapshot_is_explicitly_empty():
    spark = Mock()
    spark.sql.return_value.collect.return_value = []
    frame, snapshot = silver.read_snapshot(spark, "paytanja.bronze.transactions")
    assert snapshot is None
    spark.table.return_value.limit.assert_called_once_with(0)
    assert frame is spark.table.return_value.limit.return_value


def test_read_is_pinned_to_main_snapshot():
    spark = Mock()
    spark.sql.return_value.collect.return_value = [Mock(snapshot_id=123)]
    _, snapshot = silver.read_snapshot(spark, "paytanja.bronze.transactions")
    assert snapshot == 123
    assert spark.sql.call_args.args[0] == "SELECT * FROM paytanja.bronze.transactions VERSION AS OF 123"
