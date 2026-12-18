"""Independent local Kafka storage query. No filtering by event age."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from uuid import UUID

from producer.config import KAFKA_BOOTSTRAP_SERVERS, TRANSACTIONS_TOPIC
from streaming.cassandra_sink import CassandraConfig, write_partition

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
DEFAULT_ROOT = Path.home() / "paytanja_data" / "storage_v1"
BRONZE_ROOT = DEFAULT_ROOT.with_name("storage_v2")
RULES = {"montant_anormal", "rafale", "voyage_impossible", "commercant_risque"}


def parse_transaction(key, value):
    """Parse original Kafka bytes, preserving decimal digits and UTC microseconds."""
    if not key or not value:
        raise ValueError("empty Kafka key or value")
    obj = json.loads(value.decode("utf-8"), parse_float=Decimal)
    if not isinstance(obj, dict):
        raise ValueError("expected JSON object")
    for field in ("carte_id", "commercant_id", "ville", "tx_id", "timestamp"):
        if not isinstance(obj.get(field), str) or not obj[field].strip():
            raise ValueError(f"invalid {field}")
    if obj["carte_id"] != key.decode("utf-8"):
        raise ValueError("Kafka key mismatch")
    tx_id = UUID(obj["tx_id"])
    if str(tx_id) != obj["tx_id"].lower():
        raise ValueError("invalid UUID format")
    if obj.get("devise") != "MAD":
        raise ValueError("invalid devise")
    if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)",
                        obj["timestamp"]):
        raise ValueError("expected timezone and at most six fractional digits")
    delta = datetime.fromisoformat(obj["timestamp"]) - EPOCH
    micros = delta // datetime.resolution
    for field in ("montant", "latitude", "longitude"):
        if type(obj.get(field)) not in (int, Decimal) or not Decimal(obj[field]).is_finite():
            raise ValueError(f"invalid {field}")
    amount = Decimal(obj["montant"])
    if amount <= 0:
        raise ValueError("nonpositive montant")
    if not (-90 <= obj["latitude"] <= 90 and -180 <= obj["longitude"] <= 180):
        raise ValueError("coordinates outside range")
    # Contract validation only. Labels never enter the operational table.
    fraud = obj.get("fraude_injectee")
    label = obj.get("type_fraude_injectee")
    if (type(fraud) is not bool or "type_fraude_injectee" not in obj
            or (fraud and (not isinstance(label, str) or label not in RULES))
            or (not fraud and label is not None)):
        raise ValueError("invalid evaluation labels")
    row = (obj["carte_id"], micros, tx_id, obj["commercant_id"], amount,
           obj["devise"], obj["ville"], float(obj["latitude"]), float(obj["longitude"]))
    # Preserve all significant decimal digits, ignoring insignificant trailing zeros.
    _, digits, exponent = amount.as_tuple()
    if abs(exponent) > 10000:
        raise ValueError("unsupported decimal exponent")
    significant = "".join(map(str, digits)).rstrip("0")
    canonical = (significant, exponent + len(digits) - len(significant))
    fingerprint = sha256(repr((*row[:4], canonical, *row[5:], fraud, label)).encode()).digest()
    return row, fingerprint


def classify(records, database, spark=None):
    """Reserve identities, never skip retries. Consult persisted Bronze before either sink."""
    accepted, rejected, parsed = {}, {}, {}
    for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
        key = (record.topic, record.partition, record.offset)
        try:
            row, digest = parse_transaction(record.key, record.value)
            if spark is not None:
                # DECIMAL(38,18) supports 20 integer digits. Never silently round.
                _, digits, exponent = row[4].as_tuple()
                trailing = len(digits) - len("".join(map(str, digits)).rstrip("0"))
                if row[4].adjusted() >= 20 or exponent + trailing < -18:
                    raise ValueError("montant outside DECIMAL(38,18)")
                datetime.fromisoformat(json.loads(record.value)["timestamp"]).astimezone(timezone.utc)
            parsed[key] = row, digest, record
        except (ValueError, OverflowError, RecursionError, InvalidOperation) as error:
            rejected[key] = str(error)

    existing = {}
    if spark is not None:
        from batch.bronze import known_identities
        existing = known_identities(spark, {str(row[2]) for row, _, _ in parsed.values()})
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS identities (tx_id TEXT PRIMARY KEY, digest BLOB)")
        db.execute("""CREATE TABLE IF NOT EXISTS quarantine (
            topic TEXT, partition INTEGER, offset INTEGER, key BLOB, value BLOB,
            reason TEXT, PRIMARY KEY(topic, partition, offset))""")
        for key, (row, digest, record) in parsed.items():
            tx_id = str(row[2])
            db.execute("INSERT OR IGNORE INTO identities VALUES (?, ?)",
                       (tx_id, existing.get(tx_id, digest)))
            saved, = db.execute("SELECT digest FROM identities WHERE tx_id=?", (tx_id,)).fetchone()
            if saved != digest or existing.get(tx_id, digest) != digest:
                rejected[key] = "conflicting tx_id"
            else:
                accepted.setdefault(tx_id, (row, digest, record))
        for r in records:
            key = (r.topic, r.partition, r.offset)
            if key in rejected:
                db.execute("INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?, ?, ?, ?)",
                           (*key, r.key, r.value, rejected[key]))
    if rejected:
        print(f"storage quarantined={len(rejected)} audit={database}", flush=True)
    return accepted, rejected


def select_valid(records, database):
    accepted, _ = classify(records, database)
    return [row for row, _, _ in accepted.values()]


def store_batch(batch, batch_id, *, config, database, source=None):
    # Bounded local batches of small Kafka messages. Preserve bytes before projection.
    records = batch.collect()
    if not records:
        return
    spark = batch.sparkSession
    accepted, rejected = classify(records, database, spark if source else None)
    rows = [row for row, _, _ in accepted.values()]
    if rows:
        spark.sparkContext.parallelize(rows, min(2, len(rows))).foreachPartition(
            partial(write_partition, config=config))
    if source:
        from batch.bronze import write_bronze
        write_bronze(spark, source, records, accepted, rejected)
    print(f"storage batch={batch_id} input={len(records)} upserts={len(rows)}", flush=True)


def start_storage(spark, *, root, topic, config, brokers=KAFKA_BOOTSTRAP_SERVERS,
                  bronze=False, legacy=None, available_now=False):
    root = Path(root).expanduser().resolve()
    if bronze and (root == DEFAULT_ROOT or root == legacy):
        raise ValueError("Bronze needs a separate storage_v2 root")
    root.mkdir(parents=True, exist_ok=True)
    checkpoint = root / "checkpoint"
    database = root / "audit.sqlite3"
    if (checkpoint / "commits").exists() and not database.exists():
        raise RuntimeError("Missing storage identity index. Restore it with the checkpoint.")
    with closing(sqlite3.connect(database)) as db, db:
        if not bronze and db.execute("SELECT 1 FROM sqlite_master WHERE name='bronze_source'").fetchone():
            raise ValueError("Cannot run Cassandra-only mode on a Bronze checkpoint")
        db.execute("CREATE TABLE IF NOT EXISTS source (id INTEGER PRIMARY KEY, topic TEXT)")
        db.execute("INSERT OR IGNORE INTO source VALUES (1, ?)", (topic,))
        if db.execute("SELECT topic FROM source WHERE id=1").fetchone() != (topic,):
            raise ValueError("Use a separate storage root for each Kafka topic")
    source = None
    if bronze:
        from batch.bronze import initialize_tables, prepare_root
        source = prepare_root(root, database, topic, brokers, config, legacy)
        initialize_tables(spark)
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", brokers)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "true")
           .option("maxOffsetsPerTrigger", 500)
           .load().select("topic", "partition", "offset", "key", "value",
                          "timestampType", "timestamp"))
    raw = raw.withColumnRenamed("timestamp", "kafka_timestamp")
    writer = (raw.writeStream.queryName("paytanja_storage_v2" if bronze else "paytanja_cassandra")
              .option("checkpointLocation", str(checkpoint))
              .foreachBatch(partial(store_batch, config=config, database=database, source=source)))
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="10 seconds" if bronze else "2 seconds").start()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root")
    parser.add_argument("--topic", default=os.getenv("PAYTANJA_STORAGE_TOPIC", TRANSACTIONS_TOPIC))
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--cassandra-only", action="store_true")
    args = parser.parse_args()
    legacy = Path(os.getenv("PAYTANJA_STORAGE_ROOT", DEFAULT_ROOT)).expanduser().resolve()
    if args.cassandra_only:
        from pyspark.sql import SparkSession
        root = args.root or legacy
        spark = (SparkSession.builder.master("local[2]").appName("PayTanja-Storage")
                 .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
                 .getOrCreate())
    else:
        from batch.spark_session import create_spark
        root = args.root or os.getenv("PAYTANJA_STORAGE_V2_ROOT", BRONZE_ROOT)
        spark = create_spark("PayTanja-Storage-Bronze")
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        query = start_storage(spark, root=root, topic=args.topic,
                              config=CassandraConfig.from_env(), bronze=not args.cassandra_only,
                              legacy=legacy, available_now=args.available_now)
        query.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
