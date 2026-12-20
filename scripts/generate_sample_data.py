"""Generate fictional raw sales data for the medallion ETL demo.

The data is 100% fictional and generated locally. A handful of rows are
intentionally dirty (duplicates, missing values, mixed date formats,
negative quantities, stray whitespace / inconsistent casing) so the
silver-layer cleaning step has something real to fix.

Usage:
    python3 scripts/generate_sample_data.py
Writes: sample_data/raw_sales.csv
"""

import csv
import os
import random

random.seed(42)

REGIONS = ["North", "South", "East", "West", "Central"]
PRODUCTS = [
    ("Wireless Mouse", 799.00),
    ("Mechanical Keyboard", 2499.00),
    ("USB-C Hub", 1799.00),
    ("Laptop Stand", 1299.00),
    ("Noise-Cancelling Headphones", 4999.00),
    ("Webcam HD", 2199.00),
    ("Portable SSD 1TB", 6499.00),
    ("Monitor Light Bar", 1999.00),
]
CUSTOMERS = [
    "Aarav Traders", "BluePeak Retail", "CityMart", "DigiWorld",
    "Everline Stores", "FreshKart", "GadgetGully", "HomeNeeds",
    "InstaBuy", "Junction Electronics",
]

OUT_PATH = os.path.join(os.path.dirname(__file__), "..", "sample_data", "raw_sales.csv")


def main():
    rows = []
    order_id = 1000
    for month in (8, 9, 10):  # Aug-Oct 2026
        for _ in range(26):
            order_id += 1
            product, price = random.choice(PRODUCTS)
            qty = random.randint(1, 12)
            day = random.randint(1, 28)
            rows.append({
                "order_id": order_id,
                "order_date": f"2026-{month:02d}-{day:02d}",
                "customer": random.choice(CUSTOMERS),
                "product": product,
                "region": random.choice(REGIONS),
                "quantity": qty,
                "unit_price": f"{price:.2f}",
            })

    # --- intentionally dirty rows -------------------------------------
    rows.append(dict(rows[5]))  # exact duplicate row
    rows.append(dict(rows[20]))  # another exact duplicate
    rows.append({  # same order_id as an earlier row, different values (dup key)
        "order_id": rows[10]["order_id"], "order_date": "2026-09-14",
        "customer": "CityMart", "product": "Webcam HD", "region": "East",
        "quantity": 3, "unit_price": "2199.00",
    })
    rows.append({  # missing customer
        "order_id": 9001, "order_date": "2026-09-03", "customer": "",
        "product": "USB-C Hub", "region": "West", "quantity": 2,
        "unit_price": "1799.00",
    })
    rows.append({  # missing region
        "order_id": 9002, "order_date": "2026-10-11", "customer": "DigiWorld",
        "product": "Laptop Stand", "region": "", "quantity": 1,
        "unit_price": "1299.00",
    })
    rows.append({  # negative quantity (data-entry error)
        "order_id": 9003, "order_date": "2026-08-19", "customer": "FreshKart",
        "product": "Wireless Mouse", "region": "North", "quantity": -4,
        "unit_price": "799.00",
    })
    rows.append({  # non-ISO date format DD/MM/YYYY -> should be standardised
        "order_id": 9004, "order_date": "05/10/2026", "customer": "HomeNeeds",
        "product": "Monitor Light Bar", "region": "South", "quantity": 2,
        "unit_price": "1999.00",
    })
    rows.append({  # impossible date -> should be dropped
        "order_id": 9005, "order_date": "2026-13-40", "customer": "InstaBuy",
        "product": "Portable SSD 1TB", "region": "Central", "quantity": 1,
        "unit_price": "6499.00",
    })
    rows.append({  # whitespace + lowercase region, padded product name
        "order_id": 9006, "order_date": "2026-10-22", "customer": " GadgetGully ",
        "product": "  Wireless Mouse", "region": " north ", "quantity": 5,
        "unit_price": "799.00",
    })
    rows.append({  # missing unit_price
        "order_id": 9007, "order_date": "2026-09-27", "customer": "Everline Stores",
        "product": "Mechanical Keyboard", "region": "East", "quantity": 2,
        "unit_price": "",
    })

    random.shuffle(rows)

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["order_id", "order_date", "customer", "product",
                        "region", "quantity", "unit_price"],
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"Wrote {len(rows)} rows to {os.path.normpath(OUT_PATH)}")


if __name__ == "__main__":
    main()
