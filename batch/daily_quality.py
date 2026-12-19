"""Airflow adapter: print the validated snapshot as the final stdout line."""
from batch.data_quality import validate_silver
from batch.spark_session import create_spark


def main():
    spark = create_spark("PayTanja-Daily-Quality")
    try:
        report = validate_silver(spark)
        snapshot = report["snapshot_id"]
        if type(snapshot) is not int or not 0 < snapshot <= 2**63 - 1:
            raise RuntimeError("Missing or invalid validated snapshot")
    finally:
        spark.stop()
    # BashOperator pushes this final line to XCom after successful exit.
    print(f"PAYTANJA_SNAPSHOT_ID={snapshot}", flush=True)


if __name__ == "__main__":
    main()
