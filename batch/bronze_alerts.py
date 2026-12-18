"""Durable alert ingestion, independent of the detector and transaction storage."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import partial
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
from uuid import UUID

from batch.bronze import COORDS, META, NS, inspect_source
from batch.spark_session import CATALOG, create_spark, initialize_namespaces, warehouse_path
from producer.config import ALERTS_TOPIC, KAFKA_BOOTSTRAP_SERVERS

RULES = {"montant_anormal", "rafale", "voyage_impossible", "commercant_risque"}
DEFAULT_ROOT = Path.home() / "paytanja_data" / "alerts_v1"
CATALOG_PREFIX = f"spark.sql.catalog.{CATALOG}"
TABLE = f"{NS}.alertes"
SCHEMAS = {
    "raw_alertes": META,
    "quarantine_alertes": f"reason STRING, {META}",
    "alertes": f"""alert_id STRING, tx_id STRING, carte_id STRING, commercant_id STRING,
        timestamp STRING, detected_at STRING, ville STRING, montant DOUBLE, regle STRING,
        score DOUBLE, details STRING, event_time TIMESTAMP, detection_time TIMESTAMP,
        fingerprint BINARY, {META}""",
}


def _timestamp(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)", value
    ):
        raise ValueError("invalid timestamp format")
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def _number(value, name):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError(f"invalid {name}")
    return float(value)


def parse_alert(key, value):
    """Validate the published JSON, not an internal Spark alert row."""
    if not key or not value:
        raise ValueError("empty Kafka key or value")
    obj = json.loads(value.decode("utf-8"))
    if not isinstance(obj, dict):
        raise ValueError("expected JSON object")
    fields = ("alert_id", "tx_id", "carte_id", "commercant_id", "timestamp",
              "detected_at", "ville", "regle")
    for field in fields:
        if not isinstance(obj.get(field), str) or not obj[field].strip():
            raise ValueError(f"invalid {field}")
    tx_id = str(UUID(obj["tx_id"]))
    if tx_id != obj["tx_id"]:
        raise ValueError("expected canonical transaction UUID")
    rule = obj["regle"]
    if rule not in RULES:
        raise ValueError("unknown rule")
    alert_id = sha256(f"{tx_id}:{rule}".encode()).hexdigest()
    if obj["alert_id"] != alert_id or key.decode("utf-8") != alert_id:
        raise ValueError("alert_id or Kafka key mismatch")
    event_time = _timestamp(obj["timestamp"])
    detection_time = _timestamp(obj["detected_at"])
    amount = _number(obj.get("montant"), "montant")
    score = _number(obj.get("score"), "score")
    if amount <= 0 or not 0 <= score <= 1:
        raise ValueError("amount or score outside allowed range")
    if not isinstance(obj.get("details"), dict):
        raise ValueError("details must be a JSON object")
    details = json.dumps(obj["details"], sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False)
    # A different detection timestamp is expected on retry. Keep first accepted
    # alert, but retain every raw occurrence for audit. Changes to substantive
    # detection evidence are flagged rather than overwriting historical evidence.
    core = (alert_id, tx_id, obj["carte_id"], obj["commercant_id"],
            event_time.isoformat(), obj["ville"], amount, rule, score, details)
    fingerprint = sha256(json.dumps(core, ensure_ascii=False, allow_nan=False).encode()).digest()
    return (alert_id, tx_id, obj["carte_id"], obj["commercant_id"], obj["timestamp"],
            obj["detected_at"], obj["ville"], amount, rule, score, details,
            event_time, detection_time, fingerprint)


def initialize_tables(spark):
    spark.conf.set(f"{CATALOG_PREFIX}.cache-enabled", "false")
    initialize_namespaces(spark)
    for name, schema in SCHEMAS.items():
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {NS}.{name} ({schema})
                      USING iceberg TBLPROPERTIES ('format-version'='2')""")


def bind_source(root, topic, brokers):
    """Never silently reuse offsets with a different source or warehouse."""
    root = Path(root).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    source, bounds = inspect_source(brokers, topic)
    binding = {"source_id": source, "topic": topic, "warehouse": str(warehouse_path())}
    manifest = root / "alert_source.json"
    if manifest.exists():
        saved = json.loads(manifest.read_text(encoding="utf-8"))
        if saved["binding"] != binding:
            raise ValueError("Alert source or warehouse changed; use a new root")
    else:
        if (root / "checkpoint").exists():
            raise ValueError("Unbound checkpoint: restore its alert_source.json")
        pending = root / "alert_source.tmp"
        pending.write_text(json.dumps({"binding": binding, "initial_offsets": bounds}),
                           encoding="utf-8")
        pending.replace(manifest)
    if any(low for low, _ in bounds.values()):
        print("WARNING: alert offsets below retained bounds are unavailable", flush=True)
    return source


@contextmanager
def exclusive_root(root):
    """Prevent two local alert jobs sharing one checkpoint (WSL/Linux)."""
    import fcntl
    root = Path(root).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    with (root / "writer.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("An alert writer already owns this root") from exc
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def existing_fingerprints(spark, ids):
    if not ids:
        return {}
    spark.catalog.refreshTable(TABLE)
    table = spark.table(TABLE)
    rows = table.where(table.alert_id.isin(list(ids))).select("alert_id", "fingerprint").collect()
    return {row.alert_id: bytes(row.fingerprint) for row in rows}


def classify(records, lookup):
    """Return accepted alerts and rejection reasons; no transaction-table join."""
    parsed, rejected = {}, {}
    for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
        coords = (record.topic, record.partition, record.offset)
        try:
            parsed[coords] = parse_alert(record.key, record.value)
        except (ValueError, TypeError, OverflowError, RecursionError) as exc:
            rejected[coords] = str(exc)
    known = lookup({row[0] for row in parsed.values()})
    accepted = {}
    for coords, row in parsed.items():
        alert_id, fingerprint = row[0], row[-1]
        if alert_id in known and known[alert_id] != fingerprint:
            rejected[coords] = "conflicting alert_id"
        else:
            known.setdefault(alert_id, fingerprint)
            accepted.setdefault(alert_id, (row, coords))
    return accepted, rejected


def _merge(spark, name, rows, keys):
    if not rows:
        return
    view = f"paytanja_incoming_{name}"
    spark.createDataFrame(rows, SCHEMAS[name]).coalesce(1).createOrReplaceTempView(view)
    condition = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    try:
        spark.sql(f"""MERGE INTO {NS}.{name} AS t USING {view} AS s
                      ON {condition} WHEN NOT MATCHED THEN INSERT *""")
    finally:
        spark.catalog.dropTempView(view)


def store_batch(batch, batch_id, *, source):
    records = batch.collect()
    if not records:
        return
    spark = batch.sparkSession
    now = datetime.now(timezone.utc)
    raw = {(r.topic, r.partition, r.offset): (source, r.topic, r.partition, r.offset,
           r.kafka_timestamp, r.timestampType, r.key, r.value, now) for r in records}
    accepted, rejected = classify(records, partial(existing_fingerprints, spark))
    _merge(spark, "raw_alertes", list(raw.values()), COORDS)
    _merge(spark, "quarantine_alertes", [(reason, *raw[coords])
           for coords, reason in rejected.items()], COORDS)
    _merge(spark, "alertes", [(*row, *raw[coords]) for row, coords in accepted.values()],
           ("alert_id",))
    print(f"alerts batch={batch_id} input={len(records)} "
          f"valid_ids={len(accepted)} rejected={len(rejected)}", flush=True)


def start_alerts(spark, *, root, topic=ALERTS_TOPIC, brokers=KAFKA_BOOTSTRAP_SERVERS,
                 available_now=True):
    """Start a query; callers must ensure a single writer per warehouse/table."""
    root = Path(root).expanduser().resolve()
    source = bind_source(root, topic, brokers)
    initialize_tables(spark)
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", brokers)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "true")
           .option("maxOffsetsPerTrigger", 500)
           .load().select("topic", "partition", "offset", "key", "value",
                          "timestampType", "timestamp")
           .withColumnRenamed("timestamp", "kafka_timestamp"))
    writer = (raw.writeStream.queryName("paytanja_bronze_alerts")
              .option("checkpointLocation", (root / "checkpoint").as_uri())
              .foreachBatch(partial(store_batch, source=source)))
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="10 seconds").start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=os.getenv("PAYTANJA_ALERTS_ROOT", str(DEFAULT_ROOT)))
    parser.add_argument("--topic", default=os.getenv("PAYTANJA_ALERTS_TOPIC", ALERTS_TOPIC))
    parser.add_argument("--continuous", action="store_true",
                        help="Keep running instead of the default bounded AvailableNow")
    args = parser.parse_args()
    with exclusive_root(args.root):
        spark = create_spark("PayTanja-Bronze-Alerts")
        query = None
        try:
            query = start_alerts(spark, root=args.root, topic=args.topic,
                                 available_now=not args.continuous)
            query.awaitTermination()
        except KeyboardInterrupt:
            pass
        finally:
            if query is not None and query.isActive:
                query.stop()
            spark.stop()


if __name__ == "__main__":
    main()
