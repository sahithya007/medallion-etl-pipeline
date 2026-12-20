"""Production Airflow DAG for the medallion ETL pipeline.

This is the scheduled, production-shaped version of pipeline.py. The import
is guarded so this repository (and its tests) still runs on a machine
without Airflow installed; in production, drop this file into the Airflow
DAGs folder with the project on the Python path.

Schedule: daily at 02:00. Tasks mirror the local DAG exactly:
    extract_bronze >> clean_silver >> data_quality >> build_gold
In Azure, the same DAG can be hosted on Azure Data Factory's managed
Airflow (Azure Data Factory / Apache Airflow on Azure Data Factory), with
the step functions swapped for Databricks / PySpark jobs writing Delta Lake.
"""

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Airflow not installed (local dev / tests) - skip DAG def
    DAG = None

if DAG is not None:
    import os
    import sys
    from datetime import datetime, timedelta

    sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

    import bronze
    import silver
    import gold
    import data_quality

    DATA_DIR = os.environ.get("MEDALLION_DATA_DIR", "data")
    INPUT_CSV = os.environ.get("MEDALLION_INPUT_CSV", "sample_data/raw_sales.csv")

    def _bronze(**_):
        rows = bronze.load_raw(INPUT_CSV)
        bronze.write_bronze(rows, os.path.basename(INPUT_CSV),
                            os.path.join(DATA_DIR, "bronze", "raw_sales_bronze.csv"))

    def _silver(**_):
        rows = bronze.load_raw(INPUT_CSV)
        cleaned, _stats = silver.clean_rows(rows)
        silver.write_silver(cleaned, os.path.join(DATA_DIR, "silver", "sales_clean.csv"))

    def _quality(**_):
        import csv
        with open(os.path.join(DATA_DIR, "silver", "sales_clean.csv"),
                  newline="", encoding="utf-8") as f:
            rows = [{**r, "quantity": int(r["quantity"]),
                     "unit_price": float(r["unit_price"]),
                     "total_amount": float(r["total_amount"])}
                    for r in csv.DictReader(f)]
        results = data_quality.run_checks(rows)
        failed = [r["check"] for r in results if r["status"] == "FAIL"]
        if failed:
            raise RuntimeError(f"Data quality gate failed: {failed}")

    def _gold(**_):
        import csv
        with open(os.path.join(DATA_DIR, "silver", "sales_clean.csv"),
                  newline="", encoding="utf-8") as f:
            rows = [{**r, "quantity": int(r["quantity"]),
                     "unit_price": float(r["unit_price"]),
                     "total_amount": float(r["total_amount"])}
                    for r in csv.DictReader(f)]
        gold.write_gold(gold.build_aggregates(rows), os.path.join(DATA_DIR, "gold"))

    default_args = {
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }

    with DAG(
        dag_id="medallion_etl_pipeline",
        description="Bronze -> Silver -> DQ -> Gold sales ETL (medallion architecture)",
        default_args=default_args,
        start_date=datetime(2026, 1, 1),
        schedule="0 2 * * *",
        catchup=False,
        tags=["etl", "medallion", "sales"],
    ) as dag:
        t_bronze = PythonOperator(task_id="extract_bronze", python_callable=_bronze)
        t_silver = PythonOperator(task_id="clean_silver", python_callable=_silver)
        t_quality = PythonOperator(task_id="data_quality", python_callable=_quality)
        t_gold = PythonOperator(task_id="build_gold", python_callable=_gold)

        t_bronze >> t_silver >> t_quality >> t_gold
