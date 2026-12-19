"""Create or verify isolated Iceberg fixtures for the actual Airflow DAG."""
import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path

from batch import bronze, bronze_alerts, gold, silver
from batch.spark_session import create_spark
import silver_e2e as sample
from data_quality_e2e import fixtures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["valid", "invalid", "verify-valid", "verify-invalid"])
    args = parser.parse_args()
    root = Path(os.environ["PAYTANJA_WAREHOUSE"]).parent.resolve()
    expected_parent = (Path.home() / "paytanja_data" / "airflow_tests").resolve()
    if root.parent != expected_parent or Path(os.environ["PAYTANJA_WAREHOUSE"]).resolve() != root / "warehouse":
        raise ValueError("Refusing to use a non-test warehouse")
    if args.mode.startswith("verify"):
        if not (root / "fixture.json").exists():
            raise ValueError("Test fixture missing")
    else:
        if (root / "warehouse").exists():
            raise ValueError("Refusing to overwrite an existing warehouse")
        root.mkdir(parents=True, exist_ok=True)
        (root / "fixture.json").write_text(json.dumps({"mode": args.mode}), encoding="utf-8")
        (root / "seed.json").write_text(json.dumps({"carte_id": "TEST_CARD", "montant_moyen": 100}) + "\n", encoding="utf-8")
    spark = create_spark("PayTanja-Airflow-Fixture")
    try:
        if args.mode == "valid":
            bronze.initialize_tables(spark)
            bronze_alerts.initialize_tables(spark)
            sample.TIME = datetime.now(timezone.utc) - timedelta(minutes=1)
            sample.MICROS = (sample.TIME - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
            first, second = sample.tx(), sample.tx("montant_anormal")
            second["montant"] = Decimal("152.70")
            sample.append_tx(spark, first, 0)
            sample.append_tx(spark, second, 1)
            sample.append_alert(spark, second, "montant_anormal", 1, 0)
        elif args.mode == "invalid":
            from pyspark.sql import functions as F
            frame = fixtures(spark)
            try:
                silver.publish(spark, frame.withColumn("montant", F.lit(Decimal("-1")).cast("decimal(38,18)")))
            finally:
                frame.unpersist()
        elif args.mode == "verify-valid":
            kpi = spark.table(gold.KPIS_TABLE).collect()
            means = spark.table(gold.MEANS_TABLE).collect()
            assert len(kpi) == len(means) == 1
            assert kpi[0].nb_transactions == 2 and kpi[0].montant_total == Decimal("167.97")
            assert kpi[0].nb_alertes_montant_anormal == 1
            assert means[0].montant_moyen == 15.27 and means[0].nb_transactions == 1
            assert kpi[0].source_snapshot_id == means[0].source_snapshot_id
            print("PASS real DAG wrote correct Gold KPIs and reference")
        else:
            assert not spark.catalog.tableExists(gold.KPIS_TABLE)
            assert not spark.catalog.tableExists(gold.MEANS_TABLE)
            print("PASS failed DQ did not create either Gold table")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
