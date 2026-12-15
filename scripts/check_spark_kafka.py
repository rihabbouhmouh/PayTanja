
"""Test d'integration Spark et Kafka pour PayTanja."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType,
)

from producer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TRANSACTIONS_TOPIC,
)


# ==========================================
# 1. Schema des transactions JSON
# ==========================================

TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType()),
    StructField("carte_id", StringType()),
    StructField("commercant_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("montant", DoubleType()),
    StructField("devise", StringType()),
    StructField("ville", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("fraude_injectee", BooleanType()),
    StructField("type_fraude_injectee", StringType()),
])


# ==========================================
# 2. Initialisation Spark
# ==========================================

def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Kafka-Connection-Test")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        # ==================================
        # 3. Lecture des messages Kafka
        # ==================================

        raw_df = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS,
            )
            .option("subscribe", TRANSACTIONS_TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        # ==================================
        # 4. Conversion JSON en DataFrame
        # ==================================

        transactions = (
            raw_df
            .select(
                col("key").cast("string").alias("kafka_key"),
                col("partition"),
                col("offset"),
                from_json(
                    col("value").cast("string"),
                    TRANSACTION_SCHEMA,
                ).alias("data"),
            )
            .select(
                "kafka_key",
                "partition",
                "offset",
                "data.*",
            )
            .cache()
        )

        # ==================================
        # 5. Verification des donnees
        # ==================================

        total = transactions.count()

        unique_ids = (
            transactions
            .select("tx_id")
            .distinct()
            .count()
        )

        invalid = transactions.filter(
            col("tx_id").isNull()
            | col("carte_id").isNull()
            | col("kafka_key").isNull()
            | col("montant").isNull()
            | (col("kafka_key") != col("carte_id"))
            | (col("montant") <= 0)
        ).count()

        print("\nEXEMPLES DE TRANSACTIONS")

        transactions.select(
            "carte_id",
            "montant",
            "ville",
            "timestamp",
            "fraude_injectee",
        ).show(5, truncate=False)

        print("\nREPARTITION DES FRAUDES")

        transactions.groupBy(
            "fraude_injectee",
            "type_fraude_injectee",
        ).count().show(truncate=False)

        print("\nREPARTITION DES PARTITIONS")

        transactions.groupBy(
            "partition"
        ).count().orderBy("partition").show()

        print("\n" + "=" * 50)
        print("BILAN SPARK - KAFKA")
        print("=" * 50)

        print("Transactions lues :", total)
        print("Identifiants distincts :", unique_ids)
        print("Doublons :", total - unique_ids)
        print("Transactions invalides :", invalid)

        assert total > 0
        assert total == unique_ids
        assert invalid == 0

        print("TEST SPARK KAFKA : OK")
        print("=" * 50)

        transactions.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
