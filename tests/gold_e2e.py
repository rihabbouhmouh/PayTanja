"""Gold integration on an isolated Iceberg warehouse, no Kafka/Cassandra."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import os
from uuid import uuid4

from batch import gold, silver
from batch.data_quality import DataQualityError
from batch.spark_session import create_spark
from data_quality_e2e import fixtures

ROOT = Path.home() / "paytanja_data" / "gold_tests" / uuid4().hex[:12]


def rows(spark, table, order, ignore=()):
    spark.catalog.refreshTable(table)
    return [{k: v for k, v in r.asDict().items() if k not in ignore}
            for r in spark.table(table).orderBy(*order).collect()]


def snapshots(spark):
    return tuple(silver.read_snapshot(spark, table)[1]
                 for table in (gold.KPIS_TABLE, gold.MEANS_TABLE))


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    from pyspark.sql import functions as F

    ROOT.mkdir(parents=True)
    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    seed = ROOT / "card_means.json"
    seed.write_text("".join(json.dumps({"carte_id": card, "montant_moyen": mean}) + "\n"
                            for card, mean in (("CARD_TEST", 100), ("SEED_ONLY", 200),
                                               ("FLAGGED_ONLY", 50))), encoding="utf-8")
    spark = create_spark("PayTanja-Gold-Integration")
    fixture = None
    try:
        print("Isolated warehouse:", ROOT, flush=True)
        assert gold.bootstrap(spark, seed) == {"created": True, "cards": 3}
        assert not spark.catalog.tableExists(gold.KPIS_TABLE)
        initial = rows(spark, gold.MEANS_TABLE, ["carte_id"])
        assert all(r["source_reference"] == "provisoire" and r["nb_transactions"] == 0
                   and r["source_snapshot_id"] is None for r in initial)
        initial_snapshot = silver.read_snapshot(spark, gold.MEANS_TABLE)[1]
        assert gold.bootstrap(spark, seed) == {"created": False, "cards": 3}
        assert silver.read_snapshot(spark, gold.MEANS_TABLE)[1] == initial_snapshot
        print("PASS bootstrap and safe repeated initialization")

        fixture = fixtures(spark)
        # A missed injected fraud contributes to the mean; a false positive
        # does not. Evaluation-only labels must never affect the reference.
        base = (fixture.withColumn("fraude_injectee", ~F.col("alerte"))
                .withColumn("type_fraude_injectee",
                            F.when(~F.col("alerte"), "rafale").otherwise(F.lit(None).cast("string"))))
        flagged = base.filter("alerte")
        normal = base.filter("NOT alerte")
        yesterday = datetime.now(timezone.utc) - timedelta(days=1)
        us = (yesterday - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
        extra = (normal.withColumn("tx_id", F.lit(str(uuid4())))
                 .withColumn("carte_id", F.lit("NEW_CARD"))
                 .withColumn("ville", F.lit("Rabat"))
                 .withColumn("event_time", F.lit(yesterday))
                 .withColumn("event_time_us", F.lit(us).cast("long"))
                 .withColumn("timestamp", F.lit(yesterday.isoformat()))
                 .withColumn("jour", F.to_date("event_time")))
        fallback = (flagged.withColumn("tx_id", F.lit(str(uuid4())))
                    .withColumn("carte_id", F.lit("FLAGGED_ONLY")).withColumn("ville", F.lit("Agadir")))
        missing = (flagged.withColumn("tx_id", F.lit(str(uuid4())))
                   .withColumn("carte_id", F.lit("NO_SEED")).withColumn("ville", F.lit("Fes")))
        data = base.unionByName(extra).unionByName(fallback).unionByName(missing)
        silver.publish(spark, data)
        report = gold.run_gold(spark, seed)
        assert report["kpi_rows"] == 4 and report["cards"] == 4 and report["cards_without_reference"] == 1
        kpis = rows(spark, gold.KPIS_TABLE, ["jour", "ville"])
        tanger = next(r for r in kpis if r["ville"] == "Tanger")
        assert tanger["nb_transactions"] == 2 and tanger["montant_total"] == Decimal("167.97")
        assert tanger["nb_transactions_suspectes"] == 1 and tanger["nb_alertes_total"] == 2
        assert tanger["nb_alertes_rafale"] == 1 and tanger["nb_alertes_montant_anormal"] == 1
        assert tanger["nb_alertes_voyage_impossible"] == tanger["nb_alertes_commercant_risque"] == 0
        assert len({r["jour"] for r in kpis}) == 2
        means = {r["carte_id"]: r for r in rows(spark, gold.MEANS_TABLE, ["carte_id"], ["date_calcul"])}
        assert means["CARD_TEST"]["montant_moyen"] == 15.27
        assert means["CARD_TEST"]["nb_transactions"] == 1 and means["CARD_TEST"]["source_reference"] == "observee"
        assert means["NEW_CARD"]["montant_moyen"] == 15.27
        assert means["FLAGGED_ONLY"]["montant_moyen"] == 50 and means["FLAGGED_ONLY"]["nb_transactions"] == 0
        assert means["SEED_ONLY"]["montant_moyen"] == 200 and means["SEED_ONLY"]["source_reference"] == "provisoire"
        assert "NO_SEED" not in means
        ref = gold.load_card_reference(spark)
        assert ref.columns == ["carte_id", "montant_moyen"] and ref.count() == 4
        print("PASS daily city KPIs, four rules, exact money, Gold static reference and label independence")

        assert gold.run_gold(spark, seed, report["source_snapshot_id"]) == report
        assert rows(spark, gold.KPIS_TABLE, ["jour", "ville"]) == kpis
        assert {r["carte_id"]: r for r in rows(spark, gold.MEANS_TABLE, ["carte_id"], ["date_calcul"])} == means
        print("PASS repeated daily calculation without duplicates")

        before = snapshots(spark)
        invalid = data.withColumn("montant", F.lit(Decimal("-1")).cast("decimal(38,18)"))
        silver.publish(spark, invalid)
        try:
            gold.run_gold(spark, seed)
        except DataQualityError:
            pass
        else:
            raise AssertionError("Gold accepted invalid Silver")
        assert snapshots(spark) == before
        print("PASS blocking quality gate leaves both Gold snapshots unchanged")

        late = (normal.withColumn("tx_id", F.lit(str(uuid4())))
                .withColumn("montant", F.lit(Decimal("44.73")).cast("decimal(38,18)")))
        silver.publish(spark, data.unionByName(late))
        try:
            gold.run_gold(spark, seed, report["source_snapshot_id"])
        except ValueError as exc:
            assert "snapshot changed" in str(exc)
        else:
            raise AssertionError("Gold accepted stale validation")
        assert snapshots(spark) == before
        gold.run_gold(spark, seed)
        updated = next(r for r in rows(spark, gold.MEANS_TABLE, ["carte_id"]) if r["carte_id"] == "CARD_TEST")
        assert updated["montant_moyen"] == 30 and updated["nb_transactions"] == 2
        assert gold.bootstrap(spark, seed) == {"created": False, "cards": 4}
        assert next(r for r in rows(spark, gold.MEANS_TABLE, ["carte_id"]) if r["carte_id"] == "CARD_TEST") == updated
        print("PASS stale snapshot rejected, late data recomputed, bootstrap cannot erase observed means")
        print("PASS Gold integration complete")
    finally:
        if fixture is not None:
            fixture.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
