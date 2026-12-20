"""Offline learned fraud score; train on past Silver, evaluate on future Silver."""
import argparse
import json
import math
from pathlib import Path
import shutil
import tempfile
from uuid import uuid4

from batch.data_quality import validate_silver
from batch.evaluation import metrics, percent
from batch.silver import TABLE
from batch.spark_session import create_spark

# Explicit allowlist: no detection outputs, fraud type, labels, current Gold
# aggregates or transaction/card identifiers in the feature vector.
FEATURE_INPUTS = ("montant", "ville", "commercant_id", "event_time")
NUMERIC_FEATURES = ("amount_log", "hour_sin", "hour_cos")
CATEGORICAL_FEATURES = ("city_vec", "merchant_vec")
FEATURE_VERSION = "silver-weighted-rf-v2"
RF_PARAMS = {"numTrees": 30, "maxDepth": 5, "seed": 42}


def validate_options(train_fraction, threshold):
    if not math.isfinite(train_fraction) or not 0 < train_fraction < 1:
        raise ValueError("train_fraction must be strictly between 0 and 1")
    if not math.isfinite(threshold) or not 0 < threshold < 1:
        raise ValueError("threshold must be strictly between 0 and 1")


def require_classes(counts, split):
    if counts.get(0, 0) == 0 or counts.get(1, 0) == 0:
        raise ValueError(f"{split} requires normal and injected-fraud transactions; collect more data")


def make_split(frame, train_fraction):
    """All equal event times remain together. No random split, no future leakage."""
    from pyspark.sql import functions as F
    cutoff = frame.agg(F.percentile_approx("event_time_us", train_fraction, 10000)).first()[0]
    if cutoff is None:
        raise ValueError("Silver is empty")
    return int(cutoff), frame.filter(F.col("event_time_us") < cutoff), frame.filter(F.col("event_time_us") >= cutoff)


def population(frame):
    from pyspark.sql import functions as F
    stats = frame.agg(F.count("*").alias("rows"),
                      F.sum(F.col("fraude_injectee").cast("long")).alias("frauds"),
                      F.min("event_time_us").alias("min_us"),
                      F.max("event_time_us").alias("max_us")).first().asDict()
    stats["frauds"] = stats["frauds"] or 0
    stats["normal"] = stats["rows"] - stats["frauds"]
    return stats


def class_weights(stats):
    """Inverse class frequency, computed exclusively from the training split."""
    require_classes({0: stats["normal"], 1: stats["frauds"]}, "train")
    return {0: stats["rows"] / (2 * stats["normal"]),
            1: stats["rows"] / (2 * stats["frauds"])}


def build_pipeline():
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler
    from pyspark.ml.classification import RandomForestClassifier

    # UTC from the shared Spark session. All transformations are reproducible
    # at transaction time; vocabulary is learned ONLY by fitting on train.
    prep = SQLTransformer(statement="""SELECT *,
        LOG1P(CAST(montant AS DOUBLE)) AS amount_log,
        SIN(2 * PI() * HOUR(event_time) / 24) AS hour_sin,
        COS(2 * PI() * HOUR(event_time) / 24) AS hour_cos
        FROM __THIS__""")
    cities = StringIndexer(inputCol="ville", outputCol="city_idx", handleInvalid="keep")
    merchants = StringIndexer(inputCol="commercant_id", outputCol="merchant_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["city_idx", "merchant_idx"],
                            outputCols=list(CATEGORICAL_FEATURES), handleInvalid="keep")
    vector = VectorAssembler(inputCols=[*NUMERIC_FEATURES, *CATEGORICAL_FEATURES], outputCol="features")
    classifier = RandomForestClassifier(featuresCol="features", labelCol="label",
                                        weightCol="weight", **RF_PARAMS)
    return Pipeline(stages=[prep, cities, merchants, encoder, vector, classifier])


def predictions(model, frame, threshold):
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    # Model never sees truth or rule decisions while scoring.
    scored = model.transform(frame.select("tx_id", "event_time_us", *FEATURE_INPUTS))
    scores = scored.select("tx_id", "event_time_us",
                           vector_to_array("probability")[1].alias("fraud_score"))
    return scores.withColumn("ml_alert", F.col("fraud_score") >= threshold)


def compare(scored):
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    truth = F.col("fraude_injectee")
    expressions = [F.count("*").alias("rows"),
                   F.count(F.when(F.col("fraud_score").isNull() | F.isnan("fraud_score")
                                  | ~F.col("fraud_score").between(0, 1), 1)).alias("invalid")]
    for name, column in (("ml", "ml_alert"), ("rules", "alerte")):
        pred = F.col(column)
        conditions = {"tp": truth & pred, "fp": ~truth & pred, "tn": ~truth & ~pred, "fn": truth & ~pred}
        expressions.extend(F.count(F.when(expr, 1)).alias(f"{name}_{k}") for k, expr in conditions.items())
    counts = scored.agg(*expressions).first().asDict()
    if counts["invalid"]:
        raise RuntimeError("Invalid model scores")
    result = {}
    for name in ("ml", "rules"):
        matrix = {k: counts[f"{name}_{k}"] for k in ("tp", "fp", "tn", "fn")}
        if sum(matrix.values()) != counts["rows"]:
            raise RuntimeError("Incomplete comparison matrix")
        result[name] = metrics(**matrix)
    evaluation = scored.withColumn("label", truth.cast("double"))
    for metric, key in (("areaUnderROC", "auc_roc"), ("areaUnderPR", "auc_pr")):
        result["ml"][key] = BinaryClassificationEvaluator(rawPredictionCol="fraud_score",
                                                           labelCol="label", metricName=metric).evaluate(evaluation)
    return result


def run_ml(spark, output_root, train_fraction=0.8, threshold=0.5, reconciled=False):
    validate_options(train_fraction, threshold)
    quality = validate_silver(spark)
    from pyspark.sql import functions as F
    snapshot = int(quality["snapshot_id"])
    frame = spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {snapshot}")
    cutoff, train, test = make_split(frame, train_fraction)
    train_stats, test_stats = population(train), population(test)
    for name, stats in (("train", train_stats), ("test", test_stats)):
        require_classes({0: stats["normal"], 1: stats["frauds"]}, name)
    if train_stats["rows"] + test_stats["rows"] != quality["row_count"]:
        raise RuntimeError("Split does not match validated population")
    if train_stats["max_us"] >= test_stats["min_us"]:
        raise RuntimeError("Chronological split overlaps")

    weights = class_weights(train_stats)
    training = train.select(*FEATURE_INPUTS, F.col("fraude_injectee").cast("double").alias("label"))
    training = training.withColumn("weight", F.when(F.col("label") == 1, weights[1])
                                  .otherwise(weights[0]))
    model = build_pipeline().fit(training)
    scored = predictions(model, test, threshold).join(
        test.select("tx_id", "fraude_injectee", "alerte"), "tx_id", "inner").cache()
    staging = None
    try:
        if scored.count() != test_stats["rows"]:
            raise RuntimeError("Holdout population changed while scoring")
        comparison = compare(scored)
        score_range = scored.agg(F.min("fraud_score").alias("min"),
                                 F.max("fraud_score").alias("max")).first().asDict()
        score_status = ("constant" if score_range["min"] == score_range["max"] else
                        "no_positive_predictions" if comparison["ml"]["predicted_positive"] == 0 else
                        "all_positive_predictions" if comparison["ml"]["predicted_positive"] == test_stats["rows"] else
                        "nondegenerate")
        report = {
            "source_table": TABLE, "source_snapshot_id": snapshot,
            "feature_version": FEATURE_VERSION,
            "feature_inputs": list(FEATURE_INPUTS),
            "model": "RandomForestClassifier",
            "model_params": dict(RF_PARAMS),
            "class_weights": {"normal": weights[0], "fraud": weights[1]},
            "score_range": score_range, "score_status": score_status,
            "train_fraction_requested": train_fraction, "cutoff_event_time_us": cutoff,
            "threshold": threshold, "train": train_stats, "test": test_stats,
            "comparison": comparison,
            "rules_status": "reconciled_declared" if reconciled else "provisional",
            "limitations": [
                "Synthetic data only; no external validation or calibration.",
                "No history features for bursts or impossible travel; offline model, not a replacement for streaming rules.",
                "Categorical vocabulary is fitted on train; unseen city/merchant values use an unknown category.",
                "Fixed threshold 0.5 by default; training weights do not calibrate real fraud probabilities.",
                "Model family revised after exploratory diagnostics on earlier generated data; "
                "overlapping synthetic runs do not constitute independent confirmation.",
                "Rule baseline uses observed Silver alerts and may be incomplete until Kafka and Silver are reconciled.",
            ],
        }
        root = Path(output_root).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        target = root / f"snapshot_{snapshot}_{uuid4().hex[:12]}"
        staging = Path(tempfile.mkdtemp(prefix=".ml_staging_", dir=root))
        # Spark local absolute paths are explicitly file URIs, not HDFS.
        model.write().save((staging / "model").as_uri())
        scored.write.mode("error").parquet((staging / "holdout_scores").as_uri())
        (staging / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                                             encoding="utf-8")
        staging.rename(target)
        staging = None
        return target, report
    finally:
        scored.unpersist()
        if staging is not None:
            shutil.rmtree(staging)


def print_report(path, report):
    print(f"ML snapshot={report['source_snapshot_id']} threshold={report['threshold']}")
    print(f"Train: {report['train']}\nTest: {report['test']}")
    print(f"Rules status: {report['rules_status']}")
    print(f"Model: {report['model']} {report['model_params']}")
    print(f"Class weights: {report['class_weights']}")
    print(f"Score range: {report['score_range']} status={report['score_status']}")
    print(f"{'method':<12} {'TP':>6} {'FP':>6} {'TN':>6} {'FN':>6} {'precision':>12} {'recall':>12} {'F1':>12}")
    for name, m in report["comparison"].items():
        print(f"{name:<12} {m['tp']:>6} {m['fp']:>6} {m['tn']:>6} {m['fn']:>6} "
              f"{percent(m['precision']):>12} {percent(m['recall']):>12} {percent(m['f1']):>12}")
    print(f"ML AUC-ROC: {report['comparison']['ml']['auc_roc']:.4f}")
    print(f"ML AUC-PR:  {report['comparison']['ml']['auc_pr']:.4f}")
    print(f"Artifacts: {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-root", type=Path, default=Path.home() / "paytanja_data" / "ml_runs")
    parser.add_argument("--train-fraction", type=float, default=0.8)
    parser.add_argument("--threshold", type=float, default=0.5)
    parser.add_argument("--reconciled", action="store_true", help="Operator declares rules and Bronze/Silver reconciled")
    args = parser.parse_args()
    validate_options(args.train_fraction, args.threshold)
    spark = create_spark("PayTanja-ML")
    try:
        path, report = run_ml(spark, args.output_root, args.train_fraction, args.threshold, args.reconciled)
        print_report(path, report)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
