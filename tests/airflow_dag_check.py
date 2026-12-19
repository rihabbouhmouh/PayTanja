"""Run in the separate Airflow venv: verify the actual DAG contract."""
from pathlib import Path

from airflow.models.dagbag import DagBag

ROOT = Path(__file__).resolve().parents[1]


def main():
    bag = DagBag(dag_folder=str(ROOT / "airflow/dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags.get("paytanja_daily")
    assert dag is not None
    assert dag.max_active_runs == dag.max_active_tasks == 1
    assert not dag.catchup
    assert dag.timetable.summary == "0 2 * * *", dag.timetable.summary
    expected = {"drain_alerts": set(), "silver": {"drain_alerts"},
                "quality": {"silver"}, "gold": {"quality"}}
    assert set(dag.task_ids) == set(expected)
    for name, upstream in expected.items():
        task = dag.get_task(name)
        assert task.upstream_task_ids == upstream
        assert task.trigger_rule == "all_success" and task.retries == 1
        assert task.skip_on_exit_code == []
    assert dag.get_task("quality").do_xcom_push
    assert "ti.xcom_pull(task_ids='quality')" in dag.get_task("gold").env["PAYTANJA_EXPECTED_SNAPSHOT_ID"]
    print("PASS Airflow DAG import, 02:00 UTC, serial execution, dependencies and XCom gate")
    for task in dag.tasks:
        print(task.task_id, "upstream", sorted(task.upstream_task_ids))


if __name__ == "__main__":
    main()
