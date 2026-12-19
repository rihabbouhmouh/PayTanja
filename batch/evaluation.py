"""Transaction-level fraud evaluation on a quality-checked Silver snapshot."""
import argparse
import json
from pathlib import Path

from batch.data_quality import validate_silver
from batch.silver import TABLE, RULE_ORDER
from batch.spark_session import create_spark

RULES = ("montant_anormal", "rafale", "voyage_impossible", "commercant_risque")
assert set(RULES) == set(RULE_ORDER)


def ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def metrics(tp, fp, tn, fn):
    """Return counts and fractions; undefined metrics are None, never fabricated."""
    if any(type(n) is not int or n < 0 for n in (tp, fp, tn, fn)):
        raise ValueError("Confusion matrix counts must be nonnegative integers")
    return {
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "support": tp + fn, "predicted_positive": tp + fp,
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, tp + fn),
        "f1": ratio(2 * tp, 2 * tp + fp + fn),
    }


def evaluate_frame(frame):
    """All four confusion matrices and the global matrix in one distributed aggregation."""
    from pyspark.sql import functions as F

    expressions = [
        F.count("*").alias("total"),
        F.min("jour").alias("first_day"),
        F.max("jour").alias("last_day"),
    ]
    definitions = {}
    for rule in RULES:
        # For a non-fraud transaction the injection type is NULL, hence the
        # explicit coalesce: NULL must not vanish from the TN/FP population.
        truth = F.col("fraude_injectee") & F.coalesce(F.col("type_fraude_injectee") == rule, F.lit(False))
        definitions[rule] = (truth, F.col(f"alerte_{rule}"))
    definitions["global"] = (F.col("fraude_injectee"), F.col("alerte"))
    for name, (truth, predicted) in definitions.items():
        conditions = {"tp": truth & predicted, "fp": ~truth & predicted,
                      "tn": ~truth & ~predicted, "fn": truth & ~predicted}
        expressions.extend(F.count(F.when(condition, 1)).alias(f"{name}__{key}")
                           for key, condition in conditions.items())
    summary = frame.agg(*expressions).first().asDict()
    total = int(summary["total"])
    result = {}
    for name in definitions:
        counts = {key: int(summary[f"{name}__{key}"]) for key in ("tp", "fp", "tn", "fn")}
        if sum(counts.values()) != total:
            raise ValueError(f"Incomplete confusion matrix for {name}; invalid labels or predictions")
        result[name] = metrics(**counts)
    return {
        "transactions": total,
        "first_day": str(summary["first_day"]) if summary["first_day"] is not None else None,
        "last_day": str(summary["last_day"]) if summary["last_day"] is not None else None,
        "rules": {rule: result[rule] for rule in RULES},
        "global": result["global"],
    }


def percent(value):
    return "N/A" if value is None else f"{100 * value:.2f} %"


def critical_analysis(report):
    """Ten lines grounded in the actual snapshot, not invented performance claims."""
    rows = report["rules"]
    overall = report["global"]

    def describe(rule):
        m = rows[rule]
        return (f"{rule} : précision {percent(m['precision'])}, rappel {percent(m['recall'])}, "
                f"TP={m['tp']}, FP={m['fp']}, FN={m['fn']}.")

    return [
        f"1. Le snapshot contient {report['transactions']} transactions, dont {overall['support']} fraudes injectées.",
        "2. " + describe("montant_anormal") + " La moyenne de référence et les valeurs extrêmes influencent le seuil.",
        "3. " + describe("rafale") + " Les cinq premières transactions d'une rafale peuvent être étiquetées sans être détectables.",
        "4. " + describe("voyage_impossible") + " La première transaction d'un trajet incompatible peut rester sans alerte.",
        "5. " + describe("commercant_risque") + " Une liste de surveillance peut signaler des paiements normaux.",
        f"6. Global (au moins une règle) : précision {percent(overall['precision'])}, rappel {percent(overall['recall'])}; une transaction compte une seule fois.",
        "7. Une alerte d'une autre règle peut être un faux positif par règle mais un vrai positif global ; les deux mesures répondent à des questions différentes.",
        "8. N/A signale un dénominateur nul, et un support faible rend les mesures instables ; les vrais négatifs ne suffisent pas à juger la détection.",
        ("9. Rattrapage des flux déclaré vérifié par l'opérateur ; le programme ne le contrôle pas lui-même."
         if report["reconciliation_declared"] else
         "9. Mesures provisoires : les alertes tardives ou non encore ingérées peuvent augmenter artificiellement les faux négatifs."),
        "10. Le jeu est synthétique et dépend du générateur, du watermark et de la référence Gold ; réévaluer après intégration et sur plusieurs runs.",
    ]


def run_evaluation(spark, reconciled=False):
    quality = validate_silver(spark)
    snapshot = quality["snapshot_id"]
    frame = spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {int(snapshot)}")
    report = evaluate_frame(frame)
    if report["transactions"] != quality["row_count"]:
        raise RuntimeError("Evaluation population differs from the validated snapshot")
    report.update({
        "source_table": TABLE,
        "source_snapshot_id": snapshot,
        "reconciliation_declared": bool(reconciled),
        "status": "reconciled_declared" if reconciled else "provisional",
    })
    report["critical_analysis"] = critical_analysis(report)
    return report


def print_report(report):
    print(f"Evaluation snapshot={report['source_snapshot_id']} status={report['status']}")
    print(f"Population: {report['transactions']} transactions, {report['first_day']} – {report['last_day']}")
    print(f"{'règle':<23} {'TP':>6} {'FP':>6} {'TN':>6} {'FN':>6} {'précision':>11} {'rappel':>11} {'F1':>11}")
    for name, m in [*report["rules"].items(), ("global", report["global"])]:
        print(f"{name:<23} {m['tp']:>6} {m['fp']:>6} {m['tn']:>6} {m['fn']:>6} "
              f"{percent(m['precision']):>11} {percent(m['recall']):>11} {percent(m['f1']):>11}")
    print("\nAnalyse critique (10 lignes)")
    print("\n".join(report["critical_analysis"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reconciled", action="store_true",
                        help="Operator declares that Kafka offsets and late alerts were reconciled")
    parser.add_argument("--output", type=Path, help="Optional JSON report path")
    args = parser.parse_args()
    spark = create_spark("PayTanja-Evaluation")
    try:
        report = run_evaluation(spark, args.reconciled)
    finally:
        spark.stop()
    print_report(report)
    if args.output:
        path = args.output.expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                        encoding="utf-8")
        print(f"Report saved: {path}")


if __name__ == "__main__":
    main()
