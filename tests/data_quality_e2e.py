"""Real Spark/Iceberg quality-gate test with a disposable local warehouse."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
from pathlib import Path
from uuid import uuid4

from batch import data_quality as dq, silver
from batch.spark_session import create_spark

ROOT = Path.home() / "paytanja_data" / "quality_tests" / uuid4().hex[:12]


def fixtures(spark):
    from pyspark.sql import functions as F

    now = datetime.now(timezone.utc) - timedelta(minutes=1)
    micros = (now - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
    tx_schema = ", ".join(f"{name} {dq.REQUIRED_TYPES[name]}" for name in silver.TX_COLUMNS)
    first, second = str(uuid4()), str(uuid4())
    rows = [
        (first, "CARD_TEST", "MERCHANT_TEST", now.isoformat(), Decimal("15.27"),
         "MAD", "Tanger", 35.75, -5.8, False, None, now, micros),
        (second, "CARD_TEST", "MERCHANT_TEST", now.isoformat(), Decimal("152.70"),
         "MAD", "Tanger", 35.75, -5.8, True, "rafale", now, micros),
    ]
    tx = spark.createDataFrame(rows, tx_schema)
    a = spark.createDataFrame([
        (second, "rafale", 0.0, "CARD_TEST", "MERCHANT_TEST", "Tanger", now),
        (second, "montant_anormal", 0.9, "CARD_TEST", "MERCHANT_TEST", "Tanger", now),
    ], "tx_id STRING, regle STRING, score DOUBLE, carte_id STRING, commercant_id STRING, ville STRING, event_time TIMESTAMP")
    a = a.withColumn("alert_id", F.sha2(F.concat_ws(":", "tx_id", "regle"), 256))
    return silver.transform(tx, a).cache()


def expect_failure(spark, expected):
    try:
        dq.validate_silver(spark)
    except dq.DataQualityError as exc:
        report = exc.report
        for name in expected:
            assert report["violations"][name] > 0, report
        return report
    raise AssertionError("Data quality unexpectedly passed")


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    from pyspark.sql import functions as F

    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    spark = create_spark("PayTanja-Quality-Integration")
    valid = None
    try:
        print("Isolated warehouse:", ROOT, flush=True)
        valid = fixtures(spark)
        silver.publish(spark, valid)
        report = dq.validate_silver(spark)
        assert report["passed"] and report["row_count"] == 2
        assert report["snapshot_id"] is not None and not any(report["violations"].values())
        passed_snapshot = report["snapshot_id"]
        print("PASS valid Silver, no alerts and real zero score")

        # A malformed row and a duplicated valid ID coexist in one snapshot.
        damaged = (valid.filter("alerte")
                   .withColumn("tx_id", F.lit(None).cast("string"))
                   .withColumn("carte_id", F.lit(" "))
                   .withColumn("montant", F.lit(Decimal("-1.00")).cast("decimal(38,18)"))
                   .withColumn("ville", F.lit("Unknown"))
                   .withColumn("latitude", F.lit(95.0))
                   .withColumn("timestamp", F.lit("not-a-date"))
                   .withColumn("fraude_injectee", F.lit(False))
                   .withColumn("nb_alertes", F.lit(0).cast("long"))
                   .withColumn("score_rafale", F.lit(float("nan")))
                   .withColumn("score_max", F.lit(2.0))
                   .withColumn("alerte_montant_anormal", F.lit(None).cast("boolean"))
                   .withColumn("score_commercant_risque", F.lit(float("inf"))))
        bad = valid.unionByName(valid.filter("NOT alerte")).unionByName(damaged)
        silver.publish(spark, bad)
        failed = expect_failure(spark, [
            "duplicate_tx_id", "transaction_id", "required_identifiers", "amount",
            "currency_city", "coordinates", "event_date", "injection_labels",
            "alert_count", "alert_flag", "max_score", "score_rafale",
            "score_montant_anormal", "score_commercant_risque",
        ])
        assert failed["row_count"] == 4
        assert failed["violations"]["duplicate_tx_id"] == 1
        assert failed["snapshot_id"] != passed_snapshot
        assert spark.table(silver.TABLE).count() == 4  # no silent deletion by DQ
        assert spark.sql(f"SELECT * FROM {silver.TABLE} VERSION AS OF {passed_snapshot}").count() == 2
        print("PASS corrupt Silver blocked; counts and snapshot identity verified")

        # Separate schema and empty-data failures.
        malformed = dq.assess(valid.drop("score_max"), passed_snapshot)
        assert not malformed["passed"] and "score_max" in malformed["schema_errors"]
        wrong_type = dq.assess(valid.withColumn("montant", F.col("montant").cast("double")), passed_snapshot)
        assert not wrong_type["passed"] and "montant" in wrong_type["schema_errors"]
        print("PASS schema violations block processing")
        silver.publish(spark, valid.limit(0))
        expect_failure(spark, ["empty_silver"])
        print("PASS empty Silver blocks Gold")

        silver.publish(spark, valid)
        assert dq.validate_silver(spark)["passed"]
        print("PASS corrected Silver accepted; quality gate integration complete")
    finally:
        if valid is not None:
            valid.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
