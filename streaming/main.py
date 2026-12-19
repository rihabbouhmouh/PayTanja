"""Pipeline Spark Structured Streaming PayTanja."""

import argparse
import json
from pathlib import Path

import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)
from pyspark.sql.streaming.state import GroupStateTimeout

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TRANSACTIONS_TOPIC,
    IMPOSSIBLE_TRAVEL_WINDOW_MINUTES,
)

from streaming.fraud_rules import (
    detect_all_frauds,
    parse_timestamp,
)

from streaming.kafka_sink import publish_alerts


# ==========================================
# 1. Configuration
# ==========================================

DATA_DIR = Path.home() / "paytanja_data"

REFERENCE_DIR = DATA_DIR / "reference"

CHECKPOINT_DIR = (
    DATA_DIR / "checkpoints" / "fraud_streaming_v1"
)

WATERMARK_DELAY = "10 seconds"

HISTORY_SECONDS = (
    IMPOSSIBLE_TRAVEL_WINDOW_MINUTES * 60
)

TRIGGER_INTERVAL = "2 seconds"


# ==========================================
# 2. Schemas Spark
# ==========================================

TRANSACTION_SCHEMA = """
    tx_id STRING,
    carte_id STRING,
    commercant_id STRING,
    timestamp STRING,
    montant DOUBLE,
    devise STRING,
    ville STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    fraude_injectee BOOLEAN,
    type_fraude_injectee STRING
"""

OUTPUT_SCHEMA = StructType([
    StructField("alert_id", StringType(), False),
    StructField("tx_id", StringType(), False),
    StructField("regle", StringType(), False),
    StructField("score", DoubleType(), False),
    StructField("alert_json", StringType(), False),
])

STATE_SCHEMA = StructType([
    StructField("history_json", StringType()),
    StructField("emitted_json", StringType()),
])


# ==========================================
# 3. Initialisation Spark
# ==========================================

def create_spark(reference_source="json"):

    if reference_source == "gold":
        # Use exactly the same catalog and warehouse as the daily batch.
        from batch.spark_session import create_spark as create_iceberg_spark

        spark = create_iceberg_spark("PayTanja-Fraud-Streaming-Gold")
        spark.conf.set(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        return spark

    spark = (
        SparkSession.builder
        .appName("PayTanja-Fraud-Streaming")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ==========================================
# 4. Chargement des references
# ==========================================

def load_references(spark, reference_source="json"):

    means_path = REFERENCE_DIR / "card_means.json"

    risky_path = REFERENCE_DIR / "risky_merchants.json"

    if not risky_path.exists():
        raise FileNotFoundError(str(risky_path))

    if reference_source == "gold":
        # Explicit Gold mode never silently falls back to JSON. The loader
        # validates the reference and pins the Iceberg snapshot at startup.
        from batch.gold import load_card_reference
        means = load_card_reference(spark)
    elif reference_source == "json":
        if not means_path.exists():
            raise FileNotFoundError(str(means_path))
        means = spark.read.schema(
            "carte_id STRING, montant_moyen DOUBLE"
        ).json(str(means_path))
    else:
        raise ValueError(f"Unknown reference source: {reference_source}")

    risky_merchants = set()

    with risky_path.open(encoding="utf-8") as file:

        for line in file:

            if line.strip():

                record = json.loads(line)

                risky_merchants.add(
                    record["commercant_id"]
                )

    print("References chargees :", reference_source)
    print("Commercants a risque :", len(risky_merchants))

    return means, risky_merchants


# ==========================================
# 5. Lecture du flux Kafka
# ==========================================

def read_transactions(spark, starting_offsets):

    raw = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", TRANSACTIONS_TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "500")
        .load()
    )

    transactions = (
        raw.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(
                F.col("value").cast("string"),
                TRANSACTION_SCHEMA,
            ).alias("data"),
        )
        .select("kafka_key", "data.*")
        .withColumn(
            "event_time",
            F.try_to_timestamp("timestamp"),
        )
        .filter(
            F.col("tx_id").isNotNull()
            & F.col("carte_id").isNotNull()
            & F.col("commercant_id").isNotNull()
            & F.col("ville").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("montant").isNotNull()
            & (F.col("montant") > 0)
            & (~F.isnan("montant"))
            & F.col("latitude").between(-90, 90)
            & F.col("longitude").between(-180, 180)
            & (F.col("kafka_key") == F.col("carte_id"))
        )
        .drop(
            "kafka_key",
            "fraude_injectee",
            "type_fraude_injectee",
        )
    )

    return transactions


# ==========================================
# 6. Detection avec etat persistant
# ==========================================

def build_stateful_detector(risky_merchants):

    def detect(key, pdf_iterator, state):

        # Suppression d'un etat expire
        if state.hasTimedOut:

            state.remove()

            return

        history = []
        emitted = set()

        # Recuperer l'historique du batch precedent
        if state.exists:

            history_json, emitted_json = state.get

            history = json.loads(history_json)

            emitted = set(
                json.loads(emitted_json)
            )

        watermark_ms = state.getCurrentWatermarkMs()

        new_transactions = []

        # Lire toutes les transactions de la carte
        for pdf in pdf_iterator:

            for row in pdf.to_dict("records"):

                timestamp = parse_timestamp(
                    row["timestamp"]
                )

                event_ms = int(
                    timestamp.timestamp() * 1000
                )

                # Ignorer les evenements trop tardifs
                if (
                    watermark_ms > 0
                    and event_ms <= watermark_ms
                ):
                    continue

                mean = row["montant_moyen"]

                transaction = {
                    "tx_id": str(row["tx_id"]),
                    "carte_id": str(row["carte_id"]),
                    "commercant_id": str(row["commercant_id"]),
                    "timestamp": timestamp.isoformat(),
                    "montant": float(row["montant"]),
                    "ville": str(row["ville"]),
                    "latitude": float(row["latitude"]),
                    "longitude": float(row["longitude"]),
                    "montant_moyen": (
                        None
                        if pd.isna(mean)
                        else float(mean)
                    ),
                }

                new_transactions.append(transaction)

        # Eviter de traiter deux fois le meme tx_id
        by_id = {
            tx["tx_id"]: tx
            for tx in history
        }

        new_ids = set()

        for tx in new_transactions:

            if tx["tx_id"] not in by_id:

                by_id[tx["tx_id"]] = tx
                new_ids.add(tx["tx_id"])

        # Tri selon le temps evenementiel
        history = sorted(
            by_id.values(),
            key=lambda tx: (
                parse_timestamp(tx["timestamp"]),
                tx["tx_id"],
            ),
        )

        output = []

        if history and new_ids:

            earliest_new = min(
                parse_timestamp(tx["timestamp"])
                for tx in history
                if tx["tx_id"] in new_ids
            )

            # Reevaluer aussi les transactions ulterieures
            # potentiellement affectees par un retard
            for index, transaction in enumerate(history):

                timestamp = parse_timestamp(
                    transaction["timestamp"]
                )

                if timestamp < earliest_new:
                    continue

                previous_transactions = history[:index]

                mean = transaction["montant_moyen"]

                means = (
                    {transaction["carte_id"]: mean}
                    if mean is not None
                    else {}
                )

                alerts = detect_all_frauds(
                    transaction=transaction,
                    history=previous_transactions,
                    card_means=means,
                    risky_merchants=risky_merchants,
                )

                for alert in alerts:

                    alert_id = alert["alert_id"]

                    if alert_id in emitted:
                        continue

                    emitted.add(alert_id)

                    output.append({
                        "alert_id": alert_id,
                        "tx_id": alert["tx_id"],
                        "regle": alert["regle"],
                        "score": float(alert["score"]),
                        "alert_json": json.dumps(
                            alert,
                            ensure_ascii=False,
                        ),
                    })

        # Conserver l'historique utile par rapport
        # au watermark, pas seulement au dernier batch
        cutoff = (
            watermark_ms
            - HISTORY_SECONDS * 1000
        )

        history = [
            tx for tx in history
            if int(
                parse_timestamp(
                    tx["timestamp"]
                ).timestamp() * 1000
            ) >= cutoff
        ]

        # Nettoyer les identifiants d'alertes anciens
        import hashlib

        active_alert_ids = {
            hashlib.sha256(
                f"{tx['tx_id']}:{rule}".encode("utf-8")
            ).hexdigest()
            for tx in history
            for rule in (
                "montant_anormal",
                "rafale",
                "voyage_impossible",
                "commercant_risque",
            )
        }

        emitted.intersection_update(
            active_alert_ids
        )

        # Sauvegarde de l'etat dans Spark
        if history:

            state.update((
                json.dumps(history),
                json.dumps(sorted(emitted)),
            ))

            latest_ms = max(
                int(
                    parse_timestamp(
                        tx["timestamp"]
                    ).timestamp() * 1000
                )
                for tx in history
            )

            timeout_ms = max(
                latest_ms + HISTORY_SECONDS * 1000 + 1,
                watermark_ms + 1,
            )

            state.setTimeoutTimestamp(timeout_ms)

        else:

            state.remove()

        if output:

            yield pd.DataFrame(
                output,
                columns=[
                    "alert_id",
                    "tx_id",
                    "regle",
                    "score",
                    "alert_json",
                ],
            )

    return detect


# ==========================================
# 7. Traitement des micro-batches
# ==========================================

def process_alerts(batch_df, batch_id):

    publish_alerts(
        batch_df,
        batch_id=batch_id,
    )

    print(f"[BATCH {batch_id}] Traitement termine.")


# ==========================================
# 8. Pipeline principal
# ==========================================

def build_alert_stream(transactions, means, risky_merchants):
    """Shared streaming plan; the static reference is supplied at startup."""
    # Jointure stream-static avec les moyennes
    enriched = (
        transactions.join(
            F.broadcast(means),
            on="carte_id",
            how="left",
        )
        .withWatermark(
            "event_time",
            WATERMARK_DELAY,
        )
    )

    alerts = (
        enriched.groupBy("carte_id")
        .applyInPandasWithState(
            build_stateful_detector(
                risky_merchants
            ),
            outputStructType=OUTPUT_SCHEMA,
            stateStructType=STATE_SCHEMA,
            outputMode="Append",
            timeoutConf=(
                GroupStateTimeout.EventTimeTimeout
            ),
        )
    )
    return alerts


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default="latest",
    )

    parser.add_argument(
        "--checkpoint",
        default=str(CHECKPOINT_DIR),
    )

    parser.add_argument(
        "--available-now",
        action="store_true",
    )

    parser.add_argument(
        "--reference-source",
        choices=["json", "gold"],
        default="json",
        help="Gold mode uses the validated Iceberg reference instead of provisional JSON",
    )
    args = parser.parse_args()

    spark = create_spark(args.reference_source)

    query = None

    try:

        means, risky_merchants = load_references(
            spark, args.reference_source
        )

        transactions = read_transactions(
            spark,
            args.starting_offsets,
        )

        alerts = build_alert_stream(transactions, means, risky_merchants)

        print("=" * 55)
        print("PAYTANJA - FRAUD DETECTION STREAMING")
        print("=" * 55)
        print("Source Kafka :", TRANSACTIONS_TOPIC)
        print("Destination Kafka : alertes")
        print("Watermark :", WATERMARK_DELAY)
        print("Trigger :", TRIGGER_INTERVAL)
        print("Checkpoint :", args.checkpoint)
        print("Starting offsets :", args.starting_offsets)
        print("Reference :", args.reference_source)
        print("=" * 55)

        writer = (
            alerts.writeStream
            .outputMode("append")
            .option(
                "checkpointLocation",
                args.checkpoint,
            )
            .foreachBatch(process_alerts)
        )

        if args.available_now:

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime=TRIGGER_INTERVAL
            )

        query = writer.start()

        query.awaitTermination()

    except KeyboardInterrupt:

        print("\nArret du streaming demande.")

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()


if __name__ == "__main__":

    main()
