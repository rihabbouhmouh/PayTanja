"""Real MLlib + Iceberg integration with a completely isolated synthetic fixture."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
from uuid import uuid4

from batch import data_quality as dq, ml_score as ml, silver
from batch.spark_session import create_spark

ROOT = Path.home() / "paytanja_data" / "ml_tests" / uuid4().hex[:12]


def fixture(spark):
    from pyspark.sql import functions as F

    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    schema = ", ".join(f"{name} {dq.REQUIRED_TYPES[name]}" for name in silver.TX_COLUMNS)
    tx, alerts = [], []
    for i in range(120):
        # Pairs share a timestamp to test strict temporal boundaries.
        now = start + timedelta(seconds=i // 2)
        us = (now - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
        fraud = i % 5 == 0
        tx_id = str(uuid4())
        merchant = "M_NEW" if i >= 100 else f"M_{i % 3}"
        city = "Rabat" if i >= 100 else "Tanger"
        amount = Decimal(600 + i if fraud else 15 + i % 7)
        tx.append((tx_id, "CARD_TEST", merchant, now.isoformat(), amount, "MAD",
                   city, 35.75, -5.8, fraud, "montant_anormal" if fraud else None, now, us))
        if (fraud and i % 10 == 0) or (not fraud and i % 17 == 0):
            alerts.append((tx_id, "montant_anormal", 1.0, "CARD_TEST", merchant, city, now))
    transactions = spark.createDataFrame(tx, schema)
    a = spark.createDataFrame(alerts, "tx_id STRING, regle STRING, score DOUBLE, carte_id STRING, "
                              "commercant_id STRING, ville STRING, event_time TIMESTAMP")
    a = a.withColumn("alert_id", F.sha2(F.concat_ws(":", "tx_id", "regle"), 256))
    return silver.transform(transactions, a).cache()


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    spark = create_spark("PayTanja-ML-Integration")
    data = None
    try:
        print("Isolated warehouse:", ROOT, flush=True)
        data = fixture(spark)
        silver.publish(spark, data)
        output, report = ml.run_ml(spark, ROOT / "runs")
        ml.print_report(output, report)
        assert report["train"]["rows"] + report["test"]["rows"] == 120
        assert report["train"]["max_us"] < report["test"]["min_us"]
        assert report["train"]["frauds"] + report["test"]["frauds"] == 24
        assert all(report[s]["frauds"] and report[s]["normal"] for s in ("train", "test"))
        print("PASS chronological split with timestamp ties and both classes")
        scored = spark.read.parquet((output / "holdout_scores").as_uri())
        assert scored.count() == scored.select("tx_id").distinct().count() == report["test"]["rows"]
        assert scored.filter("fraud_score IS NULL OR isnan(fraud_score) OR fraud_score NOT BETWEEN 0 AND 1").count() == 0
        assert scored.filter("ml_alert != (fraud_score >= 0.5)").count() == 0
        assert scored.agg(F.min("event_time_us")).first()[0] >= report["cutoff_event_time_us"]
        for m in report["comparison"].values():
            assert sum(m[k] for k in ("tp", "fp", "tn", "fn")) == report["test"]["rows"]
            assert m["support"] == report["test"]["frauds"]
        assert 0 <= report["comparison"]["ml"]["auc_roc"] <= 1
        assert 0 <= report["comparison"]["ml"]["auc_pr"] <= 1
        assert report["rules_status"] == "provisional"
        assert report["model"] == "RandomForestClassifier"
        assert report["model_params"] == ml.RF_PARAMS
        assert report["class_weights"]["fraud"] > report["class_weights"]["normal"]
        assert report["score_status"] == "nondegenerate"
        assert report["score_range"]["min"] < report["score_range"]["max"]
        print("PASS bounded scores and comparable holdout matrices")
        model = PipelineModel.load((output / "model").as_uri())
        assert model.stages[-1].getWeightCol() == "weight"
        assert set(model.stages[1].labels) == {"Tanger"}
        assert "M_NEW" not in model.stages[2].labels
        assert model.stages[4].getInputCols() == [*ml.NUMERIC_FEATURES, *ml.CATEGORICAL_FEATURES]
        holdout = data.filter(F.col("event_time_us") >= report["cutoff_event_time_us"])
        again = ml.predictions(model, holdout, 0.5)
        mismatch = scored.alias("a").join(again.alias("b"), "tx_id").filter(
            F.abs(F.col("a.fraud_score") - F.col("b.fraud_score")) > 1e-10).count()
        assert mismatch == 0 and again.count() == scored.count()
        assert json.loads((output / "report.json").read_text()) == report
        assert silver.read_snapshot(spark, silver.TABLE)[1] == report["source_snapshot_id"]
        print("PASS persisted model reload, unseen categories, report and unchanged Silver")

        silver.publish(spark, data.withColumn("montant", F.lit(Decimal("-1")).cast("decimal(38,18)")))
        try:
            ml.run_ml(spark, ROOT / "runs")
        except dq.DataQualityError:
            pass
        else:
            raise AssertionError("Invalid Silver accepted")
        assert list((ROOT / "runs").iterdir()) == [output]
        print("PASS quality gate prevents training and additional outputs")
        print("PASS MLlib integration complete")
    finally:
        if data is not None:
            data.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
