"""Run the real DAG with fixture data; only Kafka ingestion is bypassed."""
import argparse
import os
from pathlib import Path

from airflow.models.dagbag import DagBag

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["valid", "invalid"])
    args = parser.parse_args()
    fixture = Path(os.environ["PAYTANJA_WAREHOUSE"]).resolve().parent
    if (fixture.parent != (Path.home() / "paytanja_data" / "airflow_tests").resolve()
            or not (fixture / "fixture.json").is_file()
            or Path(os.environ["AIRFLOW_HOME"]).resolve() != fixture / "airflow"
            or Path(os.environ["PAYTANJA_SEED"]).resolve() != fixture / "seed.json"):
        raise ValueError("Refusing to run the DAG outside the isolated test folder")
    bag = DagBag(dag_folder=str(ROOT / "airflow/dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags["paytanja_daily"]
    # Only the local debug test disables retries to avoid a two-minute wait
    # for an intentionally corrupted input; the deployed DAG keeps its retries.
    for task in dag.tasks:
        task.retries = 0
    pattern = "^drain_alerts$" if args.mode == "valid" else "^(drain_alerts|silver)$"
    run = dag.test(mark_success_pattern=pattern)
    states = {ti.task_id: ti.state for ti in run.get_task_instances()}
    print("AIRFLOW_STATES", states, flush=True)
    if args.mode == "valid":
        assert run.state == "success" and all(state == "success" for state in states.values()), states
        assert set(states) == {"drain_alerts", "silver", "quality", "gold"}
        print("PASS Airflow successful DAG with real Silver, DQ and Gold tasks")
    else:
        assert run.state == "failed" and states["quality"] == "failed" and states["gold"] == "upstream_failed", states
        print("PASS Airflow marks Gold upstream_failed when quality fails")


if __name__ == "__main__":
    main()
