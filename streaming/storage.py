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


def select_valid(records, database):
    """Durably reserve identities before writes. Equal retries MUST be reissued."""
    accepted = {}
    rejected = 0
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS identities (tx_id TEXT PRIMARY KEY, digest BLOB)")
        db.execute("""CREATE TABLE IF NOT EXISTS quarantine (
            topic TEXT, partition INTEGER, offset INTEGER, key BLOB, value BLOB,
            reason TEXT, PRIMARY KEY(topic, partition, offset))""")
        for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
            try:
                row, digest = parse_transaction(record.key, record.value)
            except (ValueError, OverflowError, RecursionError, InvalidOperation) as error:
                reason = str(error)
            else:
                tx_id = str(row[2])
                db.execute("INSERT OR IGNORE INTO identities VALUES (?, ?)", (tx_id, digest))
                saved, = db.execute("SELECT digest FROM identities WHERE tx_id=?", (tx_id,)).fetchone()
                if digest == saved:
                    accepted[tx_id] = row
                    continue
                reason = "conflicting tx_id"
            rejected += 1
            db.execute("INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?, ?, ?, ?)",
                       (record.topic, record.partition, record.offset, record.key, record.value, reason))
    if rejected:
        print(f"storage quarantined={rejected} audit={database}", flush=True)
    return list(accepted.values())


def store_batch(batch, batch_id, *, config, database):
    # Keep original Kafka records available for a future independent Bronze sink.
    # Local mode only. Keep the source cap of 500 small financial events per trigger.
    records = batch.collect()
    rows = select_valid(records, database)
    if rows:
        context = batch.sparkSession.sparkContext
        context.parallelize(rows, min(2, len(rows))).foreachPartition(
            partial(write_partition, config=config))
    print(f"storage batch={batch_id} input={len(records)} upserts={len(rows)}", flush=True)


def start_storage(spark, *, root, topic, config, brokers=KAFKA_BOOTSTRAP_SERVERS):
    root = Path(root).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    checkpoint = root / "checkpoint"
    database = root / "audit.sqlite3"
    if (checkpoint / "commits").exists() and not database.exists():
        raise RuntimeError("Missing storage identity index. Restore it with the checkpoint.")
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS source (id INTEGER PRIMARY KEY, topic TEXT)")
        db.execute("INSERT OR IGNORE INTO source VALUES (1, ?)", (topic,))
        if db.execute("SELECT topic FROM source WHERE id=1").fetchone() != (topic,):
            raise ValueError("Use a separate storage root for each Kafka topic")
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", brokers)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "true")
           .option("maxOffsetsPerTrigger", 500)
           .load().select("topic", "partition", "offset", "key", "value"))
    return (raw.writeStream.queryName("paytanja_cassandra")
            .option("checkpointLocation", str(checkpoint))
            .trigger(processingTime="2 seconds")
            .foreachBatch(partial(store_batch, config=config, database=database))
            .start())


def main():
    # Validation and partition unit tests do not need a Spark installation.
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=os.getenv("PAYTANJA_STORAGE_ROOT", DEFAULT_ROOT))
    parser.add_argument("--topic", default=os.getenv("PAYTANJA_STORAGE_TOPIC", TRANSACTIONS_TOPIC))
    args = parser.parse_args()
    spark = (SparkSession.builder.master("local[2]").appName("PayTanja-Storage")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        query = start_storage(spark, root=args.root, topic=args.topic,
                              config=CassandraConfig.from_env())
        query.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
