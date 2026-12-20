"""Silver layer: clean, standardise and validate the bronze data.

Rules applied (each dropped row is counted by reason):
  * trim whitespace on all text fields
  * standardise region casing (" north " -> "North")
  * parse dates from YYYY-MM-DD or DD/MM/YYYY into ISO YYYY-MM-DD;
    unparseable dates are dropped
  * drop rows missing a required field (order_id, customer, product, region)
  * cast quantity -> int and unit_price -> float; rows that fail to cast,
    or with quantity <= 0, or a negative unit_price, are dropped
  * de-duplicate on order_id, keeping the first occurrence
  * add derived column total_amount = quantity * unit_price
"""

import csv
import os
from datetime import datetime

REQUIRED_FIELDS = ["order_id", "customer", "product", "region"]
DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y")
SILVER_COLUMNS = ["order_id", "order_date", "customer", "product", "region",
                  "quantity", "unit_price", "total_amount"]


def parse_date(value):
    """Return an ISO date string, or None if the value cannot be parsed."""
    value = (value or "").strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def clean_rows(rows):
    """Clean raw string rows. Returns (cleaned_rows, drop_stats)."""
    cleaned = []
    seen_order_ids = set()
    stats = {"duplicates": 0, "missing_field": 0, "bad_date": 0, "bad_numbers": 0}

    for raw in rows:
        row = {k: (v.strip() if isinstance(v, str) else v) for k, v in raw.items()}

        if any(not row.get(field) for field in REQUIRED_FIELDS):
            stats["missing_field"] += 1
            continue

        iso_date = parse_date(row.get("order_date"))
        if iso_date is None:
            stats["bad_date"] += 1
            continue

        try:
            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])
        except (TypeError, ValueError):
            stats["bad_numbers"] += 1
            continue
        if quantity <= 0 or unit_price < 0:
            stats["bad_numbers"] += 1
            continue

        order_id = row["order_id"]
        if order_id in seen_order_ids:
            stats["duplicates"] += 1
            continue
        seen_order_ids.add(order_id)

        cleaned.append({
            "order_id": order_id,
            "order_date": iso_date,
            "customer": row["customer"],
            "product": row["product"],
            "region": row["region"].title(),
            "quantity": quantity,
            "unit_price": round(unit_price, 2),
            "total_amount": round(quantity * unit_price, 2),
        })

    return cleaned, stats


def write_silver(cleaned, out_path):
    """Write cleaned rows to the silver CSV. Returns rows written."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=SILVER_COLUMNS)
        writer.writeheader()
        writer.writerows(cleaned)
    return len(cleaned)
