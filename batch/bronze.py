"""Iceberg Bronze for local, single-writer micro-batches. No detection logic."""

from contextlib import closing
from datetime import datetime, timezone
import json
import sqlite3

from batch.spark_session import CATALOG, initialize_namespaces, warehouse_path

NS = f"{CATALOG}.bronze"
COORDS = ("source_id", "topic", "kafka_partition", "kafka_offset")
TX = """tx_id STRING, carte_id STRING, commercant_id STRING, timestamp STRING,
    montant DECIMAL(38,18), devise STRING, ville STRING, latitude DOUBLE,
    longitude DOUBLE, fraude_injectee BOOLEAN, type_fraude_injectee STRING,
    event_time TIMESTAMP, event_time_us BIGINT, fingerprint BINARY"""
META = """source_id STRING, topic STRING, kafka_partition INT, kafka_offset BIGINT,
    kafka_timestamp TIMESTAMP, kafka_timestamp_type INT, kafka_key BINARY,
    payload BINARY, ingested_at TIMESTAMP"""
SCHEMAS = {
    "raw_transactions": META,
    "transactions": f"{TX}, {META}",
    "quarantine": f"reason STRING, {META}",
}


def initialize_tables(spark):
    # Spark clones SQL sessions for foreachBatch. Avoid stale metadata across retries.
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
    initialize_namespaces(spark)
    for name, schema in SCHEMAS.items():
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {NS}.{name} ({schema})
                      USING iceberg TBLPROPERTIES ('format-version'='2')""")


def inspect_source(brokers, topic):
    """Capture the topic incarnation and retained [low, high) ranges without consuming."""
    from confluent_kafka import Consumer, TopicCollection, TopicPartition
    from confluent_kafka.admin import AdminClient

    settings = {"bootstrap.servers": brokers, "allow.auto.create.topics": False}
    admin = AdminClient(settings)
    descriptor = admin.describe_topics(TopicCollection([topic]))[topic].result(20)
    consumer = Consumer({**settings, "group.id": "paytanja-offset-inspection",
                         "enable.auto.commit": False})
    try:
        cluster = consumer.list_topics(timeout=15).cluster_id
        bounds = {str(p.id): consumer.get_watermark_offsets(
            TopicPartition(topic, p.id), timeout=15) for p in descriptor.partitions}
    finally:
        consumer.close()
    if not cluster or not descriptor.topic_id or not bounds:
        raise RuntimeError("Kafka cluster/topic identity unavailable")
    source = f"{cluster}/{descriptor.topic_id}"
    print("Kafka source", source, topic, "retained [low,high)", bounds, flush=True)
    return source, bounds


def prepare_root(root, database, topic, brokers, config, legacy=None):
    """Bind a fresh checkpoint to one source and destination. Never edit v1."""
    source, bounds = inspect_source(brokers, topic)
    identity = (source, str(warehouse_path()), config.keyspace)
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS bronze_source (
            source TEXT, warehouse TEXT, keyspace TEXT, initial_offsets TEXT)""")
        saved = db.execute("SELECT source, warehouse, keyspace FROM bronze_source").fetchone()
        if saved:
            if saved != identity:
                raise ValueError("Source or destination changed. Use a new storage root.")
            return source
        if (root / "checkpoint").exists():
            raise ValueError("Refusing to reuse a Cassandra-only checkpoint")
        db.execute("CREATE TABLE IF NOT EXISTS identities (tx_id TEXT PRIMARY KEY, digest BLOB)")
        if legacy is not None and legacy.exists():
            old = legacy / "audit.sqlite3"
            with closing(sqlite3.connect(old.as_uri() + "?mode=ro", uri=True)) as prior:
                if prior.execute("SELECT topic FROM source WHERE id=1").fetchone() != (topic,):
                    raise ValueError("Legacy topic mismatch")
                if prior.execute("SELECT 1 FROM sqlite_master WHERE name='identities'").fetchone():
                    db.executemany("INSERT INTO identities VALUES (?, ?)",
                                   prior.execute("SELECT tx_id,digest FROM identities"))
        db.execute("INSERT INTO bronze_source VALUES (?, ?, ?, ?)",
                   (*identity, json.dumps(bounds)))
        if any(low for low, high in bounds.values()):
            print("WARNING: offsets below the retained lower bounds are unavailable. "
                  "Check archives before claiming historical completeness.", flush=True)
    return source


def known_identities(spark, ids):
    if not ids:
        return {}
    table = spark.table(f"{NS}.transactions")
    rows = table.where(table.tx_id.isin(list(ids))).select("tx_id", "fingerprint").collect()
    return {r.tx_id: bytes(r.fingerprint) for r in rows}


def _merge(spark, name, rows, keys):
    if not rows:
        return
    # One small input partition per bounded batch. Never let two source rows
    # for a new key reach the same insertion-only MERGE.
    view = f"paytanja_incoming_{name}"
    frame = spark.createDataFrame(rows, SCHEMAS[name]).coalesce(1)
    frame.createOrReplaceTempView(view)
    condition = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    try:
        spark.sql(f"""MERGE INTO {NS}.{name} AS t USING {view} AS s
                      ON {condition} WHEN NOT MATCHED THEN INSERT *""")
    finally:
        spark.catalog.dropTempView(view)


def write_bronze(spark, source, records, accepted, rejected):
    now = datetime.now(timezone.utc)
    raw = {}
    for r in records:
        key = (r.topic, r.partition, r.offset)
        raw[key] = (source, *key, r.kafka_timestamp, r.timestampType, r.key, r.value, now)
    _merge(spark, "raw_transactions", list(raw.values()), COORDS)
    failures = [(reason, *raw[key]) for key, reason in rejected.items()]
    _merge(spark, "quarantine", failures, COORDS)
    transactions = []
    for row, digest, record in accepted.values():
        card, micros, tx_id, merchant, amount, currency, city, lat, lon = row
        obj = json.loads(record.value)
        original = obj["timestamp"]
        event_time = datetime.fromisoformat(original).astimezone(timezone.utc)
        lineage = raw[record.topic, record.partition, record.offset]
        transactions.append((str(tx_id), card, merchant, original, amount, currency,
                             city, lat, lon, obj["fraude_injectee"], obj["type_fraude_injectee"],
                             event_time, micros, digest, *lineage))
    _merge(spark, "transactions", transactions, ("tx_id",))
