# Medallion ETL Pipeline — Bronze → Silver → Gold

A small, dependency-free data engineering project that processes raw sales
data through a **medallion architecture**, with data-quality gates and an
Airflow-style DAG runner. Built entirely on the Python 3 standard library
(`csv`, `json`-free design, `sqlite3`) so it runs anywhere Python runs —
no installs, no cloud account.

## The problem

Raw operational data is messy: duplicate orders, missing customers, dates in
three different formats, negative quantities from data-entry errors. Analysts
can't trust reports built straight on top of it. This pipeline takes a raw
sales CSV and produces clean, aggregated, business-ready tables — while
proving at each layer what was kept, what was dropped, and why.

The sample data (`sample_data/raw_sales.csv`, 88 rows of fictional sales,
Aug–Oct 2026) deliberately contains dirty rows — exact duplicates, a
duplicated order key, missing customer/region, a negative quantity, a
missing price, an impossible date (`2026-13-40`), a `DD/MM/YYYY` date, and
whitespace/casing noise — so the cleaning step is demonstrable, not
theoretical. Regenerate it any time with
`python3 scripts/generate_sample_data.py`.

## Medallion architecture

| Layer | What happens | Output |
|---|---|---|
| **Bronze** | Raw file landed exactly as received, plus ingestion metadata (`_source_file`, `_ingested_at`, `_batch_id`). No cleaning — a faithful, auditable copy. | `data/bronze/raw_sales_bronze.csv` |
| **Silver** | Cleaning and standardisation: trim whitespace, normalise region casing, parse dates (`YYYY-MM-DD` and `DD/MM/YYYY`) to ISO, cast `quantity`→int / `unit_price`→float, drop rows with missing required fields, impossible dates, non-positive quantities or negative prices, de-duplicate on `order_id`, and derive `total_amount`. Every drop is counted by reason. | `data/silver/sales_clean.csv` |
| **DQ gate** | Five checks on the silver data (see below). If any check fails, the run fails before gold is built — the same way a production pipeline gates a bad batch. | logged pass/fail counts |
| **Gold** | Business aggregates: revenue by region, revenue by month, top 5 products by revenue. Published to SQLite for SQL/BI querying **and** as CSV reports. | `data/gold/sales_gold.db` + `data/gold/*.csv` |

### Data quality checks (`data_quality.py`)

1. `no_nulls_in_required_columns` — order_id / customer / product / region present
2. `unique_order_id` — no duplicate order ids survive cleaning
3. `no_negative_amounts` — quantity > 0, unit_price ≥ 0, total_amount > 0
4. `valid_regions` — referential sanity: region is one of North / South / East / West / Central
5. `valid_iso_dates` — every date parses as `YYYY-MM-DD` in a sane year range

## How to run

```bash
# 1. (optional) regenerate the fictional raw data
python3 scripts/generate_sample_data.py

# 2. run the full pipeline (bronze -> silver -> DQ -> gold)
python3 pipeline.py

# custom input / output locations if needed
python3 pipeline.py --input sample_data/raw_sales.csv --data-dir data

# 3. run the tests
python3 -m unittest discover -s tests -v

# 4. query the gold layer with SQL
python3 -c "import sqlite3; print(sqlite3.connect('data/gold/sales_gold.db').execute('SELECT * FROM gold_top_products').fetchall())"
```

`pipeline.py` is a mini DAG runner: steps declare their dependencies, are
executed in topological order, and log start/finish times plus per-step row
counts — the local equivalent of Airflow task instances.

## Real sample output

Actual output of `python3 pipeline.py` on the bundled sample data:

```
DAG order: extract_bronze -> clean_silver -> data_quality -> build_gold
START extract_bronze
DONE  extract_bronze: 88 rows
START clean_silver
      dropped: {'duplicates': 3, 'missing_field': 2, 'bad_date': 1, 'bad_numbers': 2}
DONE  clean_silver: 80 rows
START data_quality
      DQ no_nulls_in_required_columns               PASS (failed rows: 0)
      DQ unique_order_id                            PASS (failed rows: 0)
      DQ no_negative_amounts                        PASS (failed rows: 0)
      DQ valid_regions (referential sanity)         PASS (failed rows: 0)
      DQ valid_iso_dates                            PASS (failed rows: 0)
DONE  data_quality: 80 rows
START build_gold
      gold tables: {'gold_revenue_by_region': 5, 'gold_revenue_by_month': 3, 'gold_top_products': 5}
DONE  build_gold: 13 rows
==============================================================
PIPELINE SUMMARY
  extract_bronze   88 rows
  clean_silver     80 rows
  data_quality     80 rows
  build_gold       13 rows
  Top product: Noise-Cancelling Headphones - revenue 389922.00 (78 units)
  Gold SQLite DB: data/gold/sales_gold.db
==============================================================
```

Gold aggregates produced:

**Revenue by region** — West ₹362,586 (114 units) · North ₹301,357 (143) ·
Central ₹257,906 (94) · East ₹257,124 (76) · South ₹183,320 (80)

**Revenue by month** — 2026-08 ₹404,348 · 2026-09 ₹449,241 · 2026-10 ₹508,704

**Top products** — Noise-Cancelling Headphones ₹389,922 · Portable SSD 1TB
₹350,946 · USB-C Hub ₹161,910 · Mechanical Keyboard ₹157,437 · Laptop Stand ₹89,631

Tests: `Ran 10 tests — OK` (cleaning rules, drop-reason counts, date
standardisation, aggregation maths, DQ pass/fail behaviour).

## Project structure

```
medallion-etl-pipeline/
├── pipeline.py                  # mini DAG runner (local orchestration)
├── bronze.py                    # raw landing + ingestion metadata
├── silver.py                    # cleaning / standardisation rules
├── data_quality.py              # DQ checks + quality gate
├── gold.py                      # aggregates -> SQLite + CSV
├── dags/
│   └── medallion_dag.py         # production Airflow DAG (import-guarded)
├── sample_data/
│   └── raw_sales.csv            # fictional raw data incl. dirty rows
├── scripts/
│   └── generate_sample_data.py  # regenerates the sample data
└── tests/
    └── test_pipeline.py         # unittest suite (stdlib only)
```

## Tech stack

- **Python 3** (standard library only: `csv`, `sqlite3`, `datetime`, `logging`)
- **SQL / SQLite** for the gold layer
- **Airflow-style DAG orchestration** (local runner + real Airflow DAG file)
- Medallion (multi-hop) architecture, as used with **Azure Data Factory,
  Databricks and Delta Lake** in production data platforms

## Production roadmap

How this same design scales to a production Azure data platform:

1. **Orchestration** — schedule `dags/medallion_dag.py` on Apache Airflow
   (or Azure Data Factory's managed Airflow); ADF pipelines can also trigger
   each layer directly, with retries, alerting and SLA monitoring.
2. **Scale-out compute** — port the silver/gold transformations to
   **Databricks / PySpark** for partitioned processing of millions of rows
   instead of in-memory lists.
3. **Storage format** — replace CSV/SQLite with **Delta Lake** tables on
   Azure Data Lake Storage Gen2: ACID transactions, schema enforcement,
   time travel, and OPTIMIZE/Z-ORDER for query performance.
4. **Ingestion** — land files from source systems via ADF copy activities
   or Event Grid triggers into the bronze container, keeping the same
   ingestion-metadata pattern used here.
5. **Quality & observability** — promote the DQ checks to a framework
   (e.g. Great Expectations / Databricks expectations), publish row-count
   and DQ metrics to a dashboard, and quarantine failed batches instead of
   only failing the run.
6. **CI/CD** — run the unit tests in GitHub Actions on every push; deploy
   DAGs and notebooks through environment promotion (dev → test → prod).
