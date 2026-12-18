"""Opt-in Spark/Iceberg test, without Kafka or Cassandra; isolated warehouse."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import os
from pathlib import Path
from uuid import uuid4

from batch import bronze, bronze_alerts, silver
from batch.spark_session import create_spark
from streaming.fraud_rules import create_alert

ROOT = Path.home() / "paytanja_data" / "silver_tests" / uuid4().hex[:12]
TX_TABLE = bronze.NS + ".transactions"
ALERT_TABLE = bronze_alerts.TABLE
TIME = datetime(2026, 12, 18, 23, 59, 59, 123456, tzinfo=timezone.utc)
MICROS = (TIME - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)


def tx(label=None, city="Tanger"):
    return dict(tx_id=str(uuid4()), carte_id="TEST_CARD", commercant_id="TEST_M",
                timestamp=TIME.isoformat(), montant=Decimal("15.27"), devise="MAD",
                ville=city, latitude=35.75, longitude=-5.8,
                fraude_injectee=label is not None, type_fraude_injectee=label,
                event_time=TIME, event_time_us=MICROS)


def meta(offset):
    return ("test-source", "test-topic", 0, offset, TIME, 0, b"key", b"payload", TIME)


def append_tx(spark, obj, offset):
    row = tuple(obj[k] for k in silver.TX_COLUMNS) + (sha256(repr(obj).encode()).digest(),)
    spark.createDataFrame([(*row, *meta(offset))], bronze.SCHEMAS["transactions"]).writeTo(TX_TABLE).append()


def append_alert(spark, obj, rule, score, offset):
    import json
    source = dict(obj, montant=float(obj["montant"]))
    alert = create_alert(source, rule, score, {})
    row = bronze_alerts.parse_alert(alert["alert_id"].encode(), json.dumps(alert).encode())
    spark.createDataFrame([(*row, *meta(offset))], bronze_alerts.SCHEMAS["alertes"]).writeTo(ALERT_TABLE).append()


def contents(spark):
    spark.catalog.refreshTable(silver.TABLE)
    return {r.tx_id: r.asDict() for r in spark.table(silver.TABLE).collect()}


def main():
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    os.environ["PAYTANJA_WAREHOUSE"] = str(ROOT / "warehouse")
    spark = create_spark("PayTanja-Silver-Integration")
    try:
        bronze.initialize_tables(spark)
        bronze_alerts.initialize_tables(spark)
        print("Isolated warehouse:", ROOT, flush=True)
        assert silver.run_silver(spark)["transactions"] == 0
        assert contents(spark) == {}
        print("PASS empty Bronze")
        a, b, c, pending = tx("montant_anormal"), tx(), tx("rafale"), tx("voyage_impossible")
        append_tx(spark, a, 0)
        append_tx(spark, a, 1)  # exact business duplicate with different Kafka metadata
        append_tx(spark, b, 2)
        append_tx(spark, c, 3)
        append_alert(spark, a, "montant_anormal", 1, 0)
        append_alert(spark, a, "rafale", 0, 1)
        append_alert(spark, a, "rafale", 0, 2)  # logical duplicate
        append_alert(spark, pending, "voyage_impossible", 0.8, 3)
        info = silver.run_silver(spark)
        assert info["transactions"] == 3 and info["orphan_alerts"] == 1
        rows = contents(spark)
        assert spark.table(silver.TABLE).count() == 3
        x = rows[a["tx_id"]]
        assert x["nb_alertes"] == 2 and x["score_max"] == 1
        assert x["alerte_montant_anormal"] and x["alerte_rafale"] and x["score_rafale"] == 0
        assert not x["alerte_voyage_impossible"] and x["score_voyage_impossible"] is None
        assert x["fraude_injectee"] and x["type_fraude_injectee"] == "montant_anormal"
        assert x["montant"] == Decimal("15.27") and str(x["jour"]) == "2026-12-18"
        assert not rows[b["tx_id"]]["alerte"] and rows[b["tx_id"]]["score_max"] is None
        assert rows[c["tx_id"]]["fraude_injectee"] and not rows[c["tx_id"]]["alerte"]
        print("PASS deduplication, all labels, zero score, UTC date, unmatched alerts")
        assert silver.run_silver(spark) == info
        assert contents(spark) == rows and spark.table(silver.TABLE).count() == 3
        print("PASS identical rerun")
        append_alert(spark, c, "rafale", 0.6, 4)
        append_tx(spark, pending, 4)
        append_alert(spark, b, "commercant_risque", 0.9, 5)
        info = silver.run_silver(spark)
        rows = contents(spark)
        assert info["transactions"] == 4 and info["orphan_alerts"] == 0
        assert spark.table(silver.TABLE).count() == 4
        assert rows[c["tx_id"]]["alerte_rafale"] and rows[pending["tx_id"]]["alerte_voyage_impossible"]
        assert rows[b["tx_id"]]["alerte_commercant_risque"] and not rows[b["tx_id"]]["fraude_injectee"]
        print("PASS late alert and late transaction, all four rules")
        append_tx(spark, dict(a, montant=Decimal("99.00")), 5)
        try:
            silver.run_silver(spark)
        except silver.SilverDataError as exc:
            assert "Conflicting transactions" in str(exc)
        else:
            raise AssertionError("Conflicting transaction was accepted")
        assert contents(spark) == rows and spark.table(silver.TABLE).count() == 4
        print("PASS conflicting Bronze input blocks publication; previous Silver unchanged")
        print("PASS Silver integration complete")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
