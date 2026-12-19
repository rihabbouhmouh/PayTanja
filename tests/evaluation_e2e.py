"""Spark/Iceberg integration: controlled labels and predictions, never live data."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
from pathlib import Path
from uuid import uuid4

from batch import data_quality as dq, evaluation as ev, silver
from batch.spark_session import create_spark

ROOT = Path.home() / "paytanja_data" / "evaluation_tests" / uuid4().hex[:12]


def fixtures(spark):
    from pyspark.sql import functions as F

    now = datetime.now(timezone.utc) - timedelta(minutes=1)
    micros = (now - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
    tx_schema = ", ".join(f"{name} {dq.REQUIRED_TYPES[name]}" for name in silver.TX_COLUMNS)
    cases = [
        ("montant_anormal", ("montant_anormal",)),
        ("montant_anormal", ("rafale",)),
        ("rafale", ("rafale",)),
        ("rafale", ()),
        ("voyage_impossible", ("voyage_impossible",)),
        (None, ("montant_anormal", "commercant_risque")),
        (None, ()),
        ("commercant_risque", ()),
    ]
    tx_rows, alert_rows = [], []
    for truth, predictions in cases:
        tx_id = str(uuid4())
        tx_rows.append((tx_id, "CARD_TEST", "MERCHANT_TEST", now.isoformat(), Decimal("12.34"),
                        "MAD", "Tanger", 35.75, -5.8, truth is not None, truth, now, micros))
        for rule in predictions:
            alert_rows.append((tx_id, rule, 0.0 if rule == "montant_anormal" else 1.0,
                               "CARD_TEST", "MERCHANT_TEST", "Tanger", now))
    tx = spark.createDataFrame(tx_rows, tx_schema)
    a = spark.createDataFrame(alert_rows, "tx_id STRING, regle STRING, score DOUBLE, carte_id STRING, "
                                         "commercant_id STRING, ville STRING, event_time TIMESTAMP")
    a = a.withColumn("alert_id", F.sha2(F.concat_ws(":", "tx_id", "regle"), 256))
    return silver.transform(tx, a).cache()


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    from pyspark.sql import functions as F

    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    spark = create_spark("PayTanja-Evaluation-Integration")
    frame = None
    try:
        print("Isolated warehouse:", ROOT, flush=True)
        frame = fixtures(spark)
        silver.publish(spark, frame)
        report = ev.run_evaluation(spark)
        expected = {
            "montant_anormal": (1, 1, 5, 1),
            "rafale": (1, 1, 5, 1),
            "voyage_impossible": (1, 0, 7, 0),
            "commercant_risque": (0, 1, 6, 1),
            "global": (4, 1, 1, 2),
        }
        assert report["transactions"] == 8 and report["status"] == "provisional"
        for rule, counts in expected.items():
            m = report["global"] if rule == "global" else report["rules"][rule]
            assert m == ev.metrics(*counts), (rule, m)
        assert report["global"]["precision"] == 0.8
        assert report["global"]["recall"] == 4 / 6
        assert len(report["critical_analysis"]) == 10
        ev.print_report(report)
        print("PASS four exact matrices, global union, zero-score alerts and cross-rule labels")

        repeated = ev.run_evaluation(spark, reconciled=True)
        assert repeated["rules"] == report["rules"] and repeated["global"] == report["global"]
        assert repeated["source_snapshot_id"] == report["source_snapshot_id"]
        assert silver.read_snapshot(spark, silver.TABLE)[1] == report["source_snapshot_id"]
        assert repeated["status"] == "reconciled_declared"
        print("PASS repeatability and no Silver modifications")

        silver.publish(spark, frame.filter("NOT fraude_injectee AND NOT alerte"))
        no_positives = ev.run_evaluation(spark)
        assert no_positives["transactions"] == 1
        assert all(m == ev.metrics(0, 0, 1, 0)
                   for m in [*no_positives["rules"].values(), no_positives["global"]])
        print("PASS undefined precision, recall and F1 are null, not zero")

        silver.publish(spark, frame.withColumn("montant", F.lit(Decimal("-1")).cast("decimal(38,18)")))
        try:
            ev.run_evaluation(spark)
        except dq.DataQualityError as exc:
            assert exc.report["violations"]["amount"] == 8
        else:
            raise AssertionError("Invalid Silver accepted")
        print("PASS invalid Silver blocks evaluation")
        print("PASS evaluation integration complete")
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
