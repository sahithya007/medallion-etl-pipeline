"""Gold layer: business-ready aggregates from the silver data.

Produces three aggregates and publishes them twice:
  * SQLite tables in data/gold/sales_gold.db (queryable by BI tools / SQL)
  * CSV reports in data/gold/ (easy to open in Excel / share)

Aggregates:
  * revenue by region
  * revenue by month (YYYY-MM taken from the ISO order_date)
  * top products by revenue
"""

import csv
import os
import sqlite3

TOP_PRODUCTS_LIMIT = 5


def build_aggregates(cleaned):
    """Aggregate cleaned silver rows. Returns a dict of table-name -> rows.

    Each row is a tuple ready to be written to CSV or inserted into SQLite.
    """
    by_region = {}
    by_month = {}
    by_product = {}

    for row in cleaned:
        amount = row["total_amount"]
        qty = row["quantity"]

        region = by_region.setdefault(row["region"], [0, 0.0])
        region[0] += qty
        region[1] += amount

        month_key = row["order_date"][:7]  # YYYY-MM
        month = by_month.setdefault(month_key, [0, 0.0])
        month[0] += qty
        month[1] += amount

        product = by_product.setdefault(row["product"], [0, 0.0])
        product[0] += qty
        product[1] += amount

    revenue_by_region = [
        (region, vals[0], round(vals[1], 2))
        for region, vals in sorted(by_region.items(), key=lambda kv: -kv[1][1])
    ]
    revenue_by_month = [
        (month, vals[0], round(vals[1], 2))
        for month, vals in sorted(by_month.items())
    ]
    top_products = [
        (product, vals[0], round(vals[1], 2))
        for product, vals in sorted(by_product.items(), key=lambda kv: -kv[1][1])
    ][:TOP_PRODUCTS_LIMIT]

    return {
        "gold_revenue_by_region": revenue_by_region,
        "gold_revenue_by_month": revenue_by_month,
        "gold_top_products": top_products,
    }


TABLE_SCHEMAS = {
    "gold_revenue_by_region": "(region TEXT, units_sold INTEGER, revenue REAL)",
    "gold_revenue_by_month": "(month TEXT, units_sold INTEGER, revenue REAL)",
    "gold_top_products": "(product TEXT, units_sold INTEGER, revenue REAL)",
}
TABLE_HEADERS = {
    "gold_revenue_by_region": ["region", "units_sold", "revenue"],
    "gold_revenue_by_month": ["month", "units_sold", "revenue"],
    "gold_top_products": ["product", "units_sold", "revenue"],
}


def write_gold(aggregates, out_dir):
    """Write aggregates to SQLite + one CSV per table. Returns row counts."""
    os.makedirs(out_dir, exist_ok=True)
    db_path = os.path.join(out_dir, "sales_gold.db")
    if os.path.exists(db_path):
        os.remove(db_path)  # demo pipeline: rebuild gold from scratch each run

    counts = {}
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        for table, rows in aggregates.items():
            cur.execute(f"CREATE TABLE {table} {TABLE_SCHEMAS[table]}")
            placeholders = ",".join("?" * len(TABLE_HEADERS[table]))
            cur.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)
            counts[table] = len(rows)

            csv_path = os.path.join(out_dir, f"{table}.csv")
            with open(csv_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(TABLE_HEADERS[table])
                writer.writerows(rows)
        conn.commit()
    finally:
        conn.close()
    return counts
