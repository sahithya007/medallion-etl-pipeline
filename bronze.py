"""Bronze layer: land the raw file exactly as received, plus ingestion metadata.

No cleaning happens here. The point of bronze is a faithful, auditable copy
of the source so any downstream problem can be traced back to the raw data.
"""

import csv
import os
from datetime import datetime, timezone

METADATA_COLUMNS = ["_source_file", "_ingested_at", "_batch_id"]


def load_raw(csv_path):
    """Read a CSV file into a list of dicts (all values stay strings)."""
    with open(csv_path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_bronze(rows, source_name, out_path, batch_id=None):
    """Write raw rows + ingestion metadata to the bronze CSV.

    Returns the number of rows written.
    """
    if batch_id is None:
        batch_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    ingested_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    fieldnames = list(rows[0].keys()) + METADATA_COLUMNS if rows else METADATA_COLUMNS
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            out = dict(row)
            out["_source_file"] = source_name
            out["_ingested_at"] = ingested_at
            out["_batch_id"] = batch_id
            writer.writerow(out)
    return len(rows)
