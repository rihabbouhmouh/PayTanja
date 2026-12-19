"""Real Gold refresh + Spark stateful checkpoint test, isolated from Kafka/Cassandra."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
from uuid import uuid4

from batch import gold, silver
from data_quality_e2e import fixtures

ROOT = Path.home() / "paytanja_data" / "gold_streaming_tests" / uuid4().hex[:12]


def write_transactions(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def make_transaction(t, amount):
    return {"tx_id": str(uuid4()), "carte_id": "CARD_TEST", "commercant_id": "MERCHANT_TEST",
            "timestamp": t.isoformat(), "montant": amount, "ville": "Tanger", "devise": "MAD",
            "latitude": 35.75, "longitude": -5.8, "fraude_injectee": False,
            "type_fraude_injectee": None}


def drain(spark, detector, means, risky):
    from pyspark.sql import functions as F

    # Only the source/sink differ from production; the Gold join, watermark and
    # stateful detector are the very same build_alert_stream function.
    tx = (spark.readStream.schema(detector.TRANSACTION_SCHEMA)
          .json((ROOT / "input").as_uri())
          .withColumn("event_time", F.to_timestamp("timestamp"))
          .drop("fraude_injectee", "type_fraude_injectee"))
    alerts = detector.build_alert_stream(tx, means, risky)
    query = (alerts.writeStream.format("parquet").outputMode("append")
             .option("checkpointLocation", (ROOT / "checkpoint").as_uri())
             .trigger(availableNow=True).start((ROOT / "output").as_uri()))
    query.awaitTermination()
    return str(query.id)


def results(spark):
    frame = spark.read.parquet((ROOT / "output").as_uri())
    rows = frame.select("tx_id", "regle", "alert_json").collect()
    pairs = {(r.tx_id, r.regle): json.loads(r.alert_json) for r in rows}
    assert len(pairs) == len(rows)
    return pairs


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    from pyspark.sql import functions as F
    from pyspark.errors import AnalysisException
    from streaming import main as detector

    (ROOT / "input").mkdir(parents=True)
    ref = ROOT / "reference"
    ref.mkdir()
    seed = ref / "card_means.json"
    seed.write_text(json.dumps({"carte_id": "CARD_TEST", "montant_moyen": 10.0}) + "\n")
    (ref / "risky_merchants.json").write_text("")
    detector.REFERENCE_DIR = ref
    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    start = datetime.now(timezone.utc) - timedelta(seconds=60)
    initial = [make_transaction(start + timedelta(seconds=i), 150 if i == 0 else 20) for i in range(5)]
    second = make_transaction(start + timedelta(seconds=5), 150)
    third = make_transaction(start + timedelta(seconds=6), 1100)
    spark = detector.create_spark("gold")
    fixture = None
    try:
        print("Isolated root:", ROOT, flush=True)
        try:
            detector.load_references(spark, "gold")
        except AnalysisException:
            pass
        else:
            raise AssertionError("Missing Gold silently accepted")
        assert gold.bootstrap(spark, seed) == {"created": True, "cards": 1}
        means, risky = detector.load_references(spark, "gold")
        assert means.first().montant_moyen == 10.0
        write_transactions(ROOT / "input" / "first.json", initial)
        first_id = drain(spark, detector, means, risky)
        before = results(spark)
        assert set(before) == {(initial[0]["tx_id"], "montant_anormal")}
        assert before[(initial[0]["tx_id"], "montant_anormal")]["details"]["montant_moyen"] == 10
        print("PASS bootstrap Gold and initial abnormal amount, missing Gold rejected")

        fixture = fixtures(spark)
        silver.publish(spark, fixture.filter("NOT alerte").withColumn(
            "montant", F.lit(Decimal("100")).cast("decimal(38,18)")))
        gold.run_gold(spark, seed)
        assert means.first().montant_moyen == 10.0  # old query plan pinned
        fresh, _ = detector.load_references(spark, "gold")
        assert fresh.first().montant_moyen == 100.0
        print("PASS daily Gold update, old static snapshot pinned")
    finally:
        if fixture is not None:
            fixture.unpersist()
        spark.stop()

    # Actual query restart with original checkpoint and newly loaded reference.
    write_transactions(ROOT / "input" / "second.json", [second, third])
    spark = detector.create_spark("gold")
    try:
        means, risky = detector.load_references(spark, "gold")
        assert means.first().montant_moyen == 100.0
        second_id = drain(spark, detector, means, risky)
        assert second_id == first_id
        after = results(spark)
        assert after[(initial[0]["tx_id"], "montant_anormal")] == before[(initial[0]["tx_id"], "montant_anormal")]
        assert (second["tx_id"], "montant_anormal") not in after
        assert (second["tx_id"], "rafale") in after
        assert (third["tx_id"], "montant_anormal") in after
        assert after[(third["tx_id"], "montant_anormal")]["details"]["montant_moyen"] == 100.0
        assert (third["tx_id"], "rafale") in after
        assert set(after) == set(before) | {(second["tx_id"], "rafale"),
                                             (third["tx_id"], "rafale"),
                                             (third["tx_id"], "montant_anormal")}
        print("PASS same checkpoint, updated amount threshold, retained burst state, no repeated alerts")
        print("PASS Gold streaming integration complete")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
