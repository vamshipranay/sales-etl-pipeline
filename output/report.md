# Demo Sales ETL Report

> Sample/demo data only. These figures describe the supplied sample file, not a real business.

## Pipeline result

- Clean rows loaded: 26
- Rejected/quarantined rows: 5
- Completed orders in clean data: 25
- Cancelled orders retained for audit: 1
- Completed net revenue in sample: $4,729.19

## Sample-data observations

- Highest-revenue region: Ontario ($1,752.95).
- Highest-revenue product: USB-C Hub ($1,075.86).
- Rejected rows are preserved with reasons instead of being silently dropped.

## Outputs

- `clean_sales.csv`
- `rejected_rows.csv`
- `summary_by_region.csv`
- `summary_by_product.csv`
- `monthly_revenue.csv`
- SQLite database: `data/sales.db`
