"""Unit tests for the bootstrap contract and publication guards (no JVM)."""
import json
from unittest.mock import Mock, patch

import pytest

from batch import gold
from batch.data_quality import DataQualityError


def write_seed(tmp_path, rows):
    path = tmp_path / "card_means.json"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    return path


def test_seed_sorted_and_numeric(tmp_path):
    path = write_seed(tmp_path, [
        {"carte_id": "B", "montant_moyen": 12},
        {"carte_id": "A", "montant_moyen": 20.5},
    ])
    assert gold.read_seed(path) == [("A", 20.5), ("B", 12.0)]


@pytest.mark.parametrize("mean", [0, -1, float("nan"), float("inf"), True, "20", None])
def test_invalid_seed_mean(tmp_path, mean):
    path = write_seed(tmp_path, [{"carte_id": "A", "montant_moyen": mean}])
    with pytest.raises(ValueError, match="Invalid seed mean"):
        gold.read_seed(path)


def test_duplicate_seed(tmp_path):
    row = {"carte_id": "A", "montant_moyen": 12}
    with pytest.raises(ValueError, match="Duplicate seed"):
        gold.read_seed(write_seed(tmp_path, [row, row]))


def test_empty_seed(tmp_path):
    with pytest.raises(ValueError, match="Empty initial reference"):
        gold.read_seed(write_seed(tmp_path, []))


def test_invalid_card_id(tmp_path):
    with pytest.raises(ValueError, match="Invalid seed card"):
        gold.read_seed(write_seed(tmp_path, [{"carte_id": " ", "montant_moyen": 12}]))


def test_failed_quality_prevents_all_publications():
    spark = Mock()
    error = DataQualityError({"passed": False, "violations": {"amount": 1}})
    with patch.object(gold, "validate_silver", side_effect=error), \
         patch.object(gold, "publish") as publish:
        with pytest.raises(DataQualityError):
            gold.run_gold(spark)
        publish.assert_not_called()
        spark.sql.assert_not_called()


def test_snapshot_mismatch_blocks_publication():
    spark = Mock()
    with patch.object(gold, "validate_silver", return_value={"snapshot_id": 9}), \
         patch.object(gold, "publish") as publish:
        with pytest.raises(ValueError, match="snapshot changed"):
            gold.run_gold(spark, expected_snapshot_id=8)
    spark.sql.assert_not_called()
    publish.assert_not_called()


def test_bootstrap_never_overwrites_existing_means():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    with patch.object(gold, "initialize_namespaces"), \
         patch.object(gold, "load_card_reference") as load, \
         patch.object(gold, "publish") as publish:
        load.return_value.count.return_value = 500
        assert gold.bootstrap(spark) == {"created": False, "cards": 500}
    publish.assert_not_called()
