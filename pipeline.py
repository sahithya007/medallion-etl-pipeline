"""Mini DAG runner for the medallion ETL pipeline (Airflow-style).

Runs the steps in dependency order:

    extract_bronze -> clean_silver -> data_quality -> build_gold

Each step logs its start/finish time and the row counts it produced, like a
task instance in Airflow. The production scheduling version of this same DAG
lives in dags/medallion_dag.py.

Usage:
    python3 pipeline.py
    python3 pipeline.py --input sample_data/raw_sales.csv --data-dir data
"""

import argparse
import logging
import os
import sys
import time

import bronze
import silver
import gold
import data_quality

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("medallion_pipeline")


class Step:
    """One node of the DAG: a name, a callable and its upstream steps."""

    def __init__(self, name, func, depends_on=None):
        self.name = name
        self.func = func
        self.depends_on = depends_on or []


def topological_order(steps):
    """Return steps in an order where every dependency runs first."""
    ordered, done, remaining = [], set(), list(steps)
    while remaining:
        progressed = False
        for step in list(remaining):
            if all(dep in done for dep in step.depends_on):
                ordered.append(step)
                done.add(step.name)
                remaining.remove(step)
                progressed = True
        if not progressed:
            raise ValueError("Cycle or missing dependency in DAG definition")
    return ordered


def run_pipeline(input_csv, data_dir):
    bronze_path = os.path.join(data_dir, "bronze", "raw_sales_bronze.csv")
    silver_path = os.path.join(data_dir, "silver", "sales_clean.csv")
    gold_dir = os.path.join(data_dir, "gold")
    context = {}  # the "XCom": steps pass data to downstream steps here

    def extract_bronze():
        rows = bronze.load_raw(input_csv)
        written = bronze.write_bronze(rows, os.path.basename(input_csv), bronze_path)
        context["raw_rows"] = rows
        return written

    def clean_silver():
        cleaned, stats = silver.clean_rows(context["raw_rows"])
        written = silver.write_silver(cleaned, silver_path)
        context["cleaned"] = cleaned
        log.info("      dropped: %s", stats)
        return written

    def run_data_quality():
        results = data_quality.run_checks(context["cleaned"])
        context["dq_results"] = results
        for r in results:
            log.info("      DQ %-42s %s (failed rows: %d)",
                     r["check"], r["status"], r["failed_rows"])
        failed = [r for r in results if r["status"] == "FAIL"]
        if failed:
            raise RuntimeError(f"Data quality gate failed: "
                               f"{[r['check'] for r in failed]}")
        return len(context["cleaned"])

    def build_gold():
        aggregates = gold.build_aggregates(context["cleaned"])
        counts = gold.write_gold(aggregates, gold_dir)
        context["aggregates"] = aggregates
        log.info("      gold tables: %s", counts)
        return sum(counts.values())

    steps = [
        Step("extract_bronze", extract_bronze),
        Step("clean_silver", clean_silver, depends_on=["extract_bronze"]),
        Step("data_quality", run_data_quality, depends_on=["clean_silver"]),
        Step("build_gold", build_gold, depends_on=["data_quality"]),
    ]

    log.info("DAG order: %s", " -> ".join(s.name for s in topological_order(steps)))
    summary = {}
    for step in topological_order(steps):
        log.info("START %s", step.name)
        start = time.time()
        row_count = step.func()
        elapsed = time.time() - start
        summary[step.name] = row_count
        log.info("DONE  %s: %d rows (%.2fs)", step.name, row_count, elapsed)

    log.info("=" * 62)
    log.info("PIPELINE SUMMARY")
    for name, count in summary.items():
        log.info("  %-16s %d rows", name, count)
    top = context["aggregates"]["gold_top_products"]
    if top:
        log.info("  Top product: %s - revenue %.2f (%d units)",
                 top[0][0], top[0][2], top[0][1])
    log.info("  Gold SQLite DB: %s", os.path.join(gold_dir, "sales_gold.db"))
    log.info("=" * 62)
    return summary


def main():
    parser = argparse.ArgumentParser(description="Medallion ETL pipeline")
    parser.add_argument("--input", default="sample_data/raw_sales.csv",
                        help="raw source CSV (default: sample_data/raw_sales.csv)")
    parser.add_argument("--data-dir", default="data",
                        help="output root for bronze/silver/gold (default: data)")
    args = parser.parse_args()

    try:
        run_pipeline(args.input, args.data_dir)
    except Exception as exc:  # a failed step fails the run, like Airflow
        log.error("PIPELINE FAILED: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
