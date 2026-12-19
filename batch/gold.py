"""Daily Gold KPIs and static card reference, gated by Silver quality."""
import argparse
import json
import math
from pathlib import Path

from batch.data_quality import validate_silver
from batch.silver import RULE_ORDER, TABLE as SILVER_TABLE, read_snapshot
from batch.spark_session import CATALOG, create_spark, initialize_namespaces

KPIS_TABLE = f"{CATALOG}.gold.kpis_daily"
MEANS_TABLE = f"{CATALOG}.gold.card_means"
DEFAULT_SEED = Path.home() / "paytanja_data" / "reference" / "card_means.json"


def read_seed(path):
    """Validate the existing Student 1 JSON-lines reference before any publication."""
    result = {}
    with Path(path).expanduser().open(encoding="utf-8") as source:
        for line in source:
            if not line.strip():
                continue
            item = json.loads(line)
            card, mean = item["carte_id"], item["montant_moyen"]
            if not isinstance(card, str) or not card.strip() or card != card.strip():
                raise ValueError("Invalid seed card ID")
            if card in result:
                raise ValueError(f"Duplicate seed card: {card}")
            if type(mean) not in (int, float) or not math.isfinite(mean) or mean <= 0:
                raise ValueError(f"Invalid seed mean: {card}")
            result[card] = float(mean)
    if not result:
        raise ValueError("Empty initial reference")
    return sorted(result.items())


def seed_frame(spark, path):
    return spark.createDataFrame(read_seed(path), "carte_id STRING, montant_moyen DOUBLE")


def daily_kpis(frame, snapshot_id):
    from pyspark.sql import functions as F

    metrics = [
        F.count("*").alias("nb_transactions"),
        F.sum("montant").alias("montant_total"),
        F.sum(F.col("alerte").cast("long")).alias("nb_transactions_suspectes"),
        F.sum("nb_alertes").alias("nb_alertes_total"),
    ]
    metrics.extend(F.sum(F.col(f"alerte_{rule}").cast("long")).alias(f"nb_alertes_{rule}")
                   for rule in RULE_ORDER)
    return (frame.groupBy("jour", "ville").agg(*metrics)
            .withColumn("source_snapshot_id", F.lit(snapshot_id).cast("long")))


def card_means(frame, seed, snapshot_id):
    """Use only observed, non-alerted payments; never use the injection labels."""
    from pyspark.sql import functions as F

    observed = (frame.filter("NOT alerte").groupBy("carte_id")
                .agg(F.avg("montant").cast("double").alias("observed_mean"),
                     F.count("*").alias("observed_count")))
    joined = observed.join(seed, "carte_id", "full")
    return joined.select(
        "carte_id",
        F.coalesce("observed_mean", "montant_moyen").alias("montant_moyen"),
        F.coalesce("observed_count", F.lit(0).cast("long")).alias("nb_transactions"),
        F.current_timestamp().alias("date_calcul"),
        F.when(F.col("observed_count").isNotNull(), "observee")
         .otherwise("provisoire").alias("source_reference"),
        F.lit(snapshot_id).cast("long").alias("source_snapshot_id"),
    )


def provisional_means(seed):
    from pyspark.sql import functions as F

    return (seed.withColumn("nb_transactions", F.lit(0).cast("long"))
            .withColumn("date_calcul", F.current_timestamp())
            .withColumn("source_reference", F.lit("provisoire"))
            .withColumn("source_snapshot_id", F.lit(None).cast("long")))


def check_means(frame):
    """Protect streaming from missing, non-positive or ambiguous reference values."""
    from pyspark.sql import functions as F

    stats = frame.agg(
        F.count("*").alias("total"),
        F.countDistinct("carte_id").alias("distinct_cards"),
        F.count(F.when(F.expr("""NOT coalesce(
            length(trim(carte_id)) > 0 AND montant_moyen > 0
            AND NOT isnan(montant_moyen)
            AND montant_moyen < CAST('Infinity' AS DOUBLE)
            AND date_calcul IS NOT NULL AND
            ((source_reference = 'observee' AND nb_transactions > 0 AND source_snapshot_id IS NOT NULL)
             OR (source_reference = 'provisoire' AND nb_transactions = 0)), false)"""), 1)).alias("invalid")
    ).first()
    if not stats.total or stats.total != stats.distinct_cards or stats.invalid:
        raise ValueError(f"Invalid Gold reference: {stats.asDict()}")
    return stats.total


def publish(spark, table, frame):
    """Full table overwrite avoids duplicates and includes late-event corrections."""
    from pyspark.sql import functions as F

    if spark.catalog.tableExists(table):
        frame.writeTo(table).overwrite(F.lit(True))
    else:
        frame.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()


def load_card_reference(spark):
    """The streaming integration can call this once at start, with Iceberg configured."""
    frame, snapshot_id = read_snapshot(spark, MEANS_TABLE)
    if snapshot_id is None:
        raise ValueError("Gold reference has no committed snapshot")
    check_means(frame)
    print(f"Gold card reference snapshot={snapshot_id}", flush=True)
    return frame.select("carte_id", "montant_moyen")


def bootstrap(spark, seed_path=DEFAULT_SEED):
    """Explicit one-time initialization. Never overwrite an existing reference."""
    initialize_namespaces(spark)
    if spark.catalog.tableExists(MEANS_TABLE):
        return {"created": False, "cards": load_card_reference(spark).count()}
    initial = provisional_means(seed_frame(spark, seed_path))
    count = check_means(initial)
    publish(spark, MEANS_TABLE, initial)
    return {"created": True, "cards": count}


def run_gold(spark, seed_path=DEFAULT_SEED, expected_snapshot_id=None):
    # This must run before either Gold table can be written, even when called
    # directly outside Airflow. Never trust an earlier unbound PASS result.
    quality = validate_silver(spark)
    snapshot_id = quality["snapshot_id"]
    if expected_snapshot_id is not None and snapshot_id != expected_snapshot_id:
        raise ValueError("Silver snapshot changed after validation; rerun the daily pipeline")
    silver = spark.sql(f"SELECT * FROM {SILVER_TABLE} VERSION AS OF {int(snapshot_id)}")
    seed = seed_frame(spark, seed_path)
    kpis = daily_kpis(silver, snapshot_id)
    means = card_means(silver, seed, snapshot_id)
    cards = check_means(means)
    missing = (silver.select("carte_id").distinct()
               .join(means.select("carte_id"), "carte_id", "left_anti").count())
    # Force evaluation of monetary totals before publishing either table.
    kpi_rows = kpis.count()
    if kpis.filter("montant_total IS NULL OR montant_total <= 0").limit(1).count():
        raise ValueError("Invalid Gold monetary total")
    initialize_namespaces(spark)
    publish(spark, KPIS_TABLE, kpis)
    publish(spark, MEANS_TABLE, means)
    report = {"source_snapshot_id": snapshot_id, "kpi_rows": kpi_rows,
              "cards": cards, "cards_without_reference": missing}
    print("GOLD " + json.dumps(report, sort_keys=True), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", default=str(DEFAULT_SEED))
    parser.add_argument("--bootstrap", action="store_true",
                        help="Create provisional reference before the first streaming run")
    parser.add_argument("--expected-snapshot-id", type=int)
    args = parser.parse_args()
    if args.bootstrap and args.expected_snapshot_id is not None:
        parser.error("--expected-snapshot-id requires a daily calculation")
    spark = create_spark("PayTanja-Gold")
    try:
        if args.bootstrap:
            print("GOLD_BOOTSTRAP " + json.dumps(bootstrap(spark, args.seed)), flush=True)
        else:
            run_gold(spark, args.seed, args.expected_snapshot_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
