"""Data quality checks for the silver layer.

Each check returns a result dict: name, status (PASS/FAIL), failed_rows.
The pipeline logs the results and fails the run if any check fails, the
same way a production pipeline would gate a bad batch before gold.

Checks:
  1. no_nulls_in_required_columns - order_id/customer/product/region present
  2. unique_order_id               - no duplicate order ids after cleaning
  3. no_negative_amounts           - quantity > 0, unit_price >= 0, total > 0
  4. valid_regions                 - referential sanity: region must be one
                                     of the known sales regions
  5. valid_iso_dates               - every order_date parses as YYYY-MM-DD
                                     and sits inside a sane year range
"""

from datetime import datetime

KNOWN_REGIONS = {"North", "South", "East", "West", "Central"}
REQUIRED_COLUMNS = ["order_id", "customer", "product", "region"]


def _result(name, failed_rows):
    return {"check": name, "status": "PASS" if failed_rows == 0 else "FAIL",
            "failed_rows": failed_rows}


def check_no_nulls(rows):
    failed = sum(1 for r in rows if any(not str(r.get(c, "")).strip()
                                        for c in REQUIRED_COLUMNS))
    return _result("no_nulls_in_required_columns", failed)


def check_unique_order_id(rows):
    seen, dupes = set(), 0
    for r in rows:
        if r["order_id"] in seen:
            dupes += 1
        seen.add(r["order_id"])
    return _result("unique_order_id", dupes)


def check_no_negative_amounts(rows):
    failed = sum(1 for r in rows
                 if r["quantity"] <= 0 or r["unit_price"] < 0 or r["total_amount"] <= 0)
    return _result("no_negative_amounts", failed)


def check_valid_regions(rows):
    failed = sum(1 for r in rows if r["region"] not in KNOWN_REGIONS)
    return _result("valid_regions (referential sanity)", failed)


def check_valid_dates(rows):
    failed = 0
    for r in rows:
        try:
            parsed = datetime.strptime(r["order_date"], "%Y-%m-%d")
            if not (2000 <= parsed.year <= 2100):
                failed += 1
        except (ValueError, TypeError):
            failed += 1
    return _result("valid_iso_dates", failed)


ALL_CHECKS = [check_no_nulls, check_unique_order_id, check_no_negative_amounts,
              check_valid_regions, check_valid_dates]


def run_checks(rows):
    """Run every check against silver rows and return the list of results."""
    return [check(rows) for check in ALL_CHECKS]
