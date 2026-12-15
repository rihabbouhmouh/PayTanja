"""Publication des alertes PayTanja vers Kafka."""

from pyspark.sql import functions as F

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    ALERTS_TOPIC,
)


# ==========================================
# 1. Configuration Kafka
# ==========================================

KAFKA_SINK_OPTIONS = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "kafka.acks": "all",
    "kafka.enable.idempotence": "true",
    "kafka.retries": "10",
    "kafka.max.in.flight.requests.per.connection": "5",
}


# ==========================================
# 2. Preparation des messages Kafka
# ==========================================

def prepare_kafka_records(alerts_df):

    required_columns = {
        "alert_id",
        "alert_json",
    }

    missing = required_columns - set(alerts_df.columns)

    if missing:
        raise ValueError(
            f"Colonnes manquantes : {sorted(missing)}"
        )

    return alerts_df.select(
        F.col("alert_id").cast("string").alias("key"),
        F.col("alert_json").cast("string").alias("value"),
    )


# ==========================================
# 3. Publication dans Kafka
# ==========================================

def publish_alerts(alerts_df, batch_id=None):

    if alerts_df.isStreaming:
        raise ValueError(
            "publish_alerts attend un micro-batch Spark."
        )

    records = prepare_kafka_records(alerts_df)

    (
        records.write
        .format("kafka")
        .options(**KAFKA_SINK_OPTIONS)
        .option("topic", ALERTS_TOPIC)
        .save()
    )

    print(
        f"[KAFKA SINK] Batch {batch_id} : "
        f"publication terminee vers {ALERTS_TOPIC}."
    )
