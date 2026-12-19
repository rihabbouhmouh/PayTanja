"""Orchestration contract without installing Airflow/Spark in core CI."""
import os
from pathlib import Path
import subprocess
from unittest.mock import Mock, patch

import pytest

from batch import daily_quality
from batch.data_quality import DataQualityError

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def stage_env(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    stub = bin_dir / "python"
    stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@"\nexit "${STUB_EXIT:-0}"\n')
    stub.chmod(0o755)
    activate = tmp_path / "activate"
    activate.write_text(f'export PATH="{bin_dir}:$PATH"\n')
    return dict(os.environ, PAYTANJA_ACTIVATE=str(activate), PAYTANJA_SEED=str(tmp_path / "seed.json"),
                PAYTANJA_EXPECTED_SNAPSHOT_ID="PAYTANJA_SNAPSHOT_ID=123")


def launch(stage, env):
    return subprocess.run(["bash", str(ROOT / "scripts/run_daily_stage.sh"), stage],
                          env=env, capture_output=True, text=True)


@pytest.mark.parametrize("stage,module", [("alerts", "batch.bronze_alerts"),
                                          ("silver", "batch.silver"),
                                          ("quality", "batch.daily_quality")])
def test_stage_dispatch(stage_env, stage, module):
    result = launch(stage, stage_env)
    assert result.returncode == 0
    assert result.stdout.splitlines() == ["-u", "-m", module]


def test_gold_receives_quality_snapshot(stage_env):
    result = launch("gold", stage_env)
    assert result.returncode == 0
    assert result.stdout.splitlines() == ["-u", "-m", "batch.gold", "--seed",
                                           stage_env["PAYTANJA_SEED"], "--expected-snapshot-id", "123"]


@pytest.mark.parametrize("marker", ["", "None", "123", "PAYTANJA_SNAPSHOT_ID=0",
                                    "PAYTANJA_SNAPSHOT_ID=1; echo bad"])
def test_gold_rejects_invalid_xcom(stage_env, marker):
    result = launch("gold", dict(stage_env, PAYTANJA_EXPECTED_SNAPSHOT_ID=marker))
    assert result.returncode != 0 and not result.stdout


def test_failed_child_exit_propagates(stage_env):
    assert launch("quality", dict(stage_env, STUB_EXIT="7")).returncode == 7


def test_missing_environment_fails(stage_env, tmp_path):
    result = launch("silver", dict(stage_env, PAYTANJA_ACTIVATE=str(tmp_path / "absent")))
    assert result.returncode != 0


def test_quality_marker_written_only_after_success(capsys):
    spark = Mock()
    with patch.object(daily_quality, "create_spark", return_value=spark), \
         patch.object(daily_quality, "validate_silver", return_value={"snapshot_id": 123}):
        daily_quality.main()
    spark.stop.assert_called_once()
    assert capsys.readouterr().out.strip() == "PAYTANJA_SNAPSHOT_ID=123"


def test_quality_failure_does_not_emit_marker(capsys):
    spark = Mock()
    with patch.object(daily_quality, "create_spark", return_value=spark), \
         patch.object(daily_quality, "validate_silver", side_effect=DataQualityError({"passed": False})):
        with pytest.raises(DataQualityError):
            daily_quality.main()
    spark.stop.assert_called_once()
    assert "PAYTANJA_SNAPSHOT_ID=" not in capsys.readouterr().out
