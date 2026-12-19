"""Fast ML contract tests without Spark."""
from unittest.mock import Mock

import pytest

from batch import ml_score as ml
from batch.data_quality import DataQualityError


@pytest.mark.parametrize("fraction, threshold", [(0, 0.5), (1, 0.5), (float("nan"), 0.5),
                                                  (0.8, 0), (0.8, 1), (0.8, float("inf"))])
def test_invalid_options(fraction, threshold):
    with pytest.raises(ValueError):
        ml.validate_options(fraction, threshold)


def test_fixed_options_and_feature_allowlist():
    ml.validate_options(0.8, 0.5)
    assert ml.FEATURE_INPUTS == ("montant", "ville", "commercant_id", "event_time")
    assert set(ml.NUMERIC_FEATURES) == {"amount_log", "hour_sin", "hour_cos"}
    assert set(ml.CATEGORICAL_FEATURES) == {"city_vec", "merchant_vec"}


@pytest.mark.parametrize("counts", [{}, {0: 50}, {1: 5}, {0: 50, 1: 0}])
def test_single_class_rejected(counts):
    with pytest.raises(ValueError, match="collect more data"):
        ml.require_classes(counts, "test")


def test_both_classes_required():
    ml.require_classes({0: 30, 1: 2}, "train")


def test_quality_failure_blocks_training(monkeypatch, tmp_path):
    spark = Mock()
    monkeypatch.setattr(ml, "validate_silver", Mock(side_effect=DataQualityError({"passed": False})))
    with pytest.raises(DataQualityError):
        ml.run_ml(spark, tmp_path)
    spark.sql.assert_not_called()
    assert not list(tmp_path.iterdir())
