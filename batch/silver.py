"""Deterministic full-refresh Silver from a pair of Iceberg Bronze snapshots."""
from batch.bronze import NS as BRONZE
from batch.bronze_alerts import RULES
from batch.spark_session import CATALOG, create_spark, initialize_namespaces

TABLE = f"{CATALOG}.silver.transactions"
TX_COLUMNS = (
    "tx_id", "carte_id", "commercant_id", "timestamp", "montant", "devise",
    "ville", "latitude", "longitude", "fraude_injectee", "type_fraude_injectee",
    "event_time", "event_time_us",
)
ALERT_COLUMNS = (
    "alert_id", "tx_id", "regle", "score", "carte_id", "commercant_id",
    "ville", "event_time",
)
RULE_ORDER = tuple(sorted(RULES))


class SilverDataError(ValueError):
    """Refuse to publish an ambiguous or invalid Silver dataset."""


def read_snapshot(spark, table):
    """Pin each source independently; a freshly created empty table has no snapshot."""
    spark.catalog.refreshTable(table)
    refs = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    if not refs:
        return spark.table(table).limit(0), None
    snapshot = int(refs[0].snapshot_id)
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot}"), snapshot


def reject_if(frame, expression, message):
    if frame.filter(expression).limit(1).count():
        raise SilverDataError(message)


def assert_unique(frame, keys, message):
    if frame.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise SilverDataError(message)


def transform(transactions, alerts):
    """One row per tx_id. Labels are carried through, not used in alert aggregation."""
    from pyspark.sql import functions as F

    tx = transactions.select(*TX_COLUMNS).distinct()
    # Preserve monetary precision and the original UTC event instant from Bronze.
    known_rules = ", ".join(f"'{rule}'" for rule in RULE_ORDER)
    reject_if(tx, f"""NOT coalesce(
        tx_id RLIKE '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'
        AND length(trim(carte_id)) > 0 AND length(trim(commercant_id)) > 0
        AND length(trim(ville)) > 0 AND devise = 'MAD'
        AND montant > 0 AND latitude BETWEEN -90 AND 90
        AND longitude BETWEEN -180 AND 180
        AND event_time IS NOT NULL AND event_time_us = unix_micros(event_time)
        AND try_cast(timestamp AS TIMESTAMP) = event_time
        AND ((fraude_injectee = true AND type_fraude_injectee IN ({known_rules}))
             OR (fraude_injectee = false AND type_fraude_injectee IS NULL)), false)
        """, "Invalid Bronze transaction; investigate Bronze/quarantine before retry")
    assert_unique(tx, ["tx_id"], "Conflicting transactions for the same tx_id")

    a = alerts.select(*ALERT_COLUMNS).distinct()
    reject_if(a, f"""NOT coalesce(
        regle IN ({known_rules}) AND score BETWEEN 0 AND 1
        AND alert_id = sha2(concat(tx_id, ':', regle), 256)
        AND length(trim(carte_id)) > 0 AND length(trim(commercant_id)) > 0
        AND length(trim(ville)) > 0 AND event_time IS NOT NULL, false)
        """, "Invalid Bronze alert")
    assert_unique(a, ["alert_id"], "Conflicting alerts for the same alert_id")

    # An unmatched alert can be legitimate while transaction storage is catching up.
    # Never invent a transaction, but reject inconsistent identity on existing ones.
    matched = a.alias("a").join(tx.alias("t"), "tx_id", "inner")
    reject_if(matched, """NOT ((a.carte_id <=> t.carte_id) AND
        (a.commercant_id <=> t.commercant_id) AND (a.ville <=> t.ville) AND
        (a.event_time <=> t.event_time))""", "Alert identity disagrees with its transaction")

    metrics = [F.count("*").alias("nb_alertes"), F.max("score").alias("score_max")]
    for rule in RULE_ORDER:
        metrics.append(F.max(F.when(F.col("regle") == rule, F.col("score")))
                       .alias(f"score_{rule}"))
    grouped = a.groupBy("tx_id").agg(*metrics)
    result = (tx.join(grouped, "tx_id", "left")
              .withColumn("jour", F.to_date("event_time"))
              .withColumn("nb_alertes", F.coalesce(F.col("nb_alertes"), F.lit(0).cast("long")))
              .withColumn("alerte", F.col("nb_alertes") > 0))
    for rule in RULE_ORDER:
        # A zero score can be a genuine alert; absence is represented by NULL.
        result = result.withColumn(f"alerte_{rule}", F.col(f"score_{rule}").isNotNull())
    return result


def publish(spark, frame):
    """Atomic table-level overwrite, not append. Do not run multiple Silver writers."""
    from pyspark.sql import functions as F

    initialize_namespaces(spark)
    if spark.catalog.tableExists(TABLE):
        frame.writeTo(TABLE).overwrite(F.lit(True))
    else:
        frame.writeTo(TABLE).using("iceberg").tableProperty("format-version", "2").create()


def run_silver(spark):
    """Return counts and source snapshot IDs for the daily orchestration log."""
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise SilverDataError("Silver requires UTC Spark session timezone")
    transactions, tx_snapshot = read_snapshot(spark, f"{BRONZE}.transactions")
    alerts, alert_snapshot = read_snapshot(spark, f"{BRONZE}.alertes")
    frame = transform(transactions, alerts)
    result = {
        "transaction_snapshot": tx_snapshot,
        "alert_snapshot": alert_snapshot,
        "transactions": frame.count(),
        "orphan_alerts": (alerts.select("alert_id", "tx_id").distinct()
                          .join(transactions.select("tx_id").distinct(), "tx_id", "left_anti")
                          .count()),
    }
    publish(spark, frame)
    print(f"Silver published: {result}", flush=True)
    return result


def main():
    spark = create_spark("PayTanja-Silver")
    try:
        run_silver(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
