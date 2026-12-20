# Sales ETL Pipeline

A Python/Pandas ETL portfolio project using a small, clearly labelled **sample/demo dataset**. It demonstrates ingestion, cleaning, validation, quarantine of bad rows, SQLite loading, SQL analysis, and report generation.

## What was built

- Reads messy CSV data with inconsistent capitalization, whitespace, date formats, currency symbols, duplicates, missing values, and invalid quantities.
- Normalizes region/product/segment/status text and parses dates and numeric fields.
- Validates required fields, positive quantities, discount range, status values, and duplicate order IDs.
- Calculates gross revenue, discount amount, and net revenue.
- Quarantines rejected rows with explicit reasons instead of silently dropping them.
- Loads clean data, rejected rows, and pipeline-run metadata into SQLite with constraints and indexes.
- Runs SQL aggregation queries by region, product, and month.
- Exports clean/rejected/summary CSV files and a Markdown report.

## Architecture

```text
data/raw_sales.csv
      -> Pandas cleaning + validation (src/etl.py)
      -> clean_sales + rejected_rows + pipeline_runs (SQLite)
      -> SQL summaries (sql/analysis.sql)
      -> CSV outputs + report.md
```

SQLite is used so the project runs anywhere. The schema and SQL are intentionally simple and could be moved to PostgreSQL with a database driver and migration tool.

## Run

```bash
python3 src/etl.py
```

## Test

```bash
python3 -m unittest discover -s test -v
```

## Outputs

Generated in `output/`: `clean_sales.csv`, `rejected_rows.csv`, `summary_by_region.csv`, `summary_by_product.csv`, `monthly_revenue.csv`, and `report.md`. The database is generated at `data/sales.db`.

## Interview talking points

- Why quarantine invalid rows instead of dropping them?
- How duplicate order IDs are detected.
- Why revenue is calculated after validation.
- Difference between cancelled orders retained for audit and completed orders used in revenue summaries.
- How this would scale: scheduled orchestration, incremental loads, schema migrations, data-quality tests, cloud storage, and a warehouse.
