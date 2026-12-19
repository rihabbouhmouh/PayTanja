"""Blocking Silver quality gate; an invalid dataset must never feed Gold."""
import json

from batch.silver import RULE_ORDER, TABLE, read_snapshot
from batch.spark_session import create_spark

REQUIRED_TYPES = {
    "tx_id": "string", "carte_id": "string", "commercant_id": "string",
    "timestamp": "string", "montant": "decimal(38,18)", "devise": "string",
    "ville": "string", "latitude": "double", "longitude": "double",
    "fraude_injectee": "boolean", "type_fraude_injectee": "string",
    "event_time": "timestamp", "event_time_us": "bigint", "jour": "date",
    "nb_alertes": "bigint", "alerte": "boolean", "score_max": "double",
    **{f"alerte_{rule}": "boolean" for rule in RULE_ORDER},
    **{f"score_{rule}": "double" for rule in RULE_ORDER},
}
UUID_PATTERN = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
CITIES = ("Tanger", "Casablanca", "Rabat", "Marrakech", "Fes", "Agadir")


class DataQualityError(RuntimeError):
    """Raised to fail the Airflow task. Report is JSON-serializable."""

    def __init__(self, report):
        self.report = report
        super().__init__("Silver data quality FAILED: " + json.dumps(report, ensure_ascii=False))


def schema_errors(actual):
    """Return missing/type-changed required columns; extra columns are harmless."""
    return {
        name: {"expected": kind, "actual": actual.get(name)}
        for name, kind in REQUIRED_TYPES.items()
        if actual.get(name) != kind
    }


def validity_checks():
    """SQL predicates that must be true (NULL is invalid except explicit nullable fields)."""
    names = ", ".join(f"'{rule}'" for rule in RULE_ORDER)
    cities = ", ".join(f"'{city}'" for city in CITIES)
    flag_count = " + ".join(f"CAST(alerte_{rule} AS BIGINT)" for rule in RULE_ORDER)
    max_score = "greatest(" + ", ".join(f"score_{rule}" for rule in RULE_ORDER) + ")"
    checks = {
        "transaction_id": f"tx_id RLIKE '{UUID_PATTERN}'",
        "required_identifiers": "length(trim(carte_id)) > 0 AND length(trim(commercant_id)) > 0",
        "amount": "montant > 0",
        "currency_city": f"devise = 'MAD' AND ville IN ({cities})",
        "coordinates": "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
        "event_date": """event_time IS NOT NULL AND event_time_us = unix_micros(event_time)
            AND timestamp RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$'
            AND try_cast(timestamp AS TIMESTAMP) = event_time
            AND jour = to_date(event_time)
            AND event_time <= current_timestamp() + INTERVAL 5 MINUTES""",
        "injection_labels": f"""(fraude_injectee = true AND type_fraude_injectee IN ({names}))
            OR (fraude_injectee = false AND type_fraude_injectee IS NULL)""",
        "alert_count": f"nb_alertes BETWEEN 0 AND {len(RULE_ORDER)} AND nb_alertes = ({flag_count})",
        "alert_flag": "alerte = (nb_alertes > 0)",
        "max_score": f"(score_max IS NULL OR score_max BETWEEN 0 AND 1) AND (score_max <=> {max_score})",
    }
    # Explicit null checks preserve valid scores of zero and distinguish no alert.
    for rule in RULE_ORDER:
        checks[f"score_{rule}"] = f"""(score_{rule} IS NULL OR score_{rule} BETWEEN 0 AND 1)
            AND alerte_{rule} = (score_{rule} IS NOT NULL)"""
    return checks


def assess(frame, snapshot_id):
    """Aggregate error counts in one Spark query. Never modify Silver."""
    from pyspark.sql import functions as F

    report = {"table": TABLE, "snapshot_id": snapshot_id, "row_count": None,
              "schema_errors": schema_errors(dict(frame.dtypes)), "violations": {}}
    if frame.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        report["violations"]["timezone_not_utc"] = 1
    if report["schema_errors"] or report["violations"]:
        report["passed"] = False
        return report

    # count(id)-countDistinct(id) counts extra occurrences, excluding null
    # identifiers; null identifiers are counted separately by transaction_id.
    expressions = [
        F.count("*").alias("row_count"),
        (F.count("tx_id") - F.countDistinct("tx_id")).alias("duplicate_tx_id"),
    ]
    for name, predicate in validity_checks().items():
        invalid = F.expr(f"NOT coalesce(({predicate}), false)")
        expressions.append(F.count(F.when(invalid, 1)).alias(name))
    stats = frame.agg(*expressions).first().asDict()
    report["row_count"] = stats.pop("row_count")
    report["violations"] = {name: int(count) for name, count in stats.items()}
    report["violations"]["empty_silver"] = int(report["row_count"] == 0)
    report["violations"]["missing_snapshot"] = int(snapshot_id is None)
    report["passed"] = not any(report["violations"].values())
    return report


def require_quality(report):
    """Give the next step only a successful quality result."""
    if not report["passed"]:
        raise DataQualityError(report)
    return report


def validate_silver(spark):
    """Check one pinned snapshot, log its report, and raise on a critical failure."""
    frame, snapshot_id = read_snapshot(spark, TABLE)
    report = assess(frame, snapshot_id)
    print("DATA_QUALITY " + json.dumps(report, ensure_ascii=False, sort_keys=True), flush=True)
    return require_quality(report)


def main():
    spark = create_spark("PayTanja-Data-Quality")
    try:
        validate_silver(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
