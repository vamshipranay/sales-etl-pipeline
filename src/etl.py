"""ETL pipeline for a small, clearly labelled demo sales dataset.

Extract: read a messy CSV.
Transform: normalize text/dates/numbers, validate rows, calculate revenue,
           deduplicate orders, and quarantine invalid records with reasons.
Load: write clean/rejected rows and run metadata to SQLite, then export
      analysis-ready CSV files and a Markdown report using SQL queries.
"""
from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_COLUMNS = [
    "order_id", "order_date", "region", "product", "quantity",
    "unit_price", "discount_pct", "customer_segment", "status",
]


def clean_sales(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    missing = [c for c in REQUIRED_COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    df = raw.copy()
    df["_source_row"] = range(2, len(df) + 2)  # CSV line number including header

    for col in ["region", "product", "customer_segment", "status"]:
        df[col] = df[col].astype("string").str.strip().str.title()
    df["product"] = df["product"].replace({"Usb-C Hub": "USB-C Hub"})
    df["status"] = df["status"].str.lower().map(
        {"completed": "Completed", "cancelled": "Cancelled", "canceled": "Cancelled"}
    ).fillna(df["status"])

    df["order_id"] = pd.to_numeric(df["order_id"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(
        df["unit_price"].astype("string").str.replace(r"[^0-9.\-]", "", regex=True),
        errors="coerce",
    )
    df["discount_pct"] = pd.to_numeric(df["discount_pct"], errors="coerce").fillna(0)
    df["order_date_parsed"] = pd.to_datetime(df["order_date"], errors="coerce", format="mixed")

    reasons: list[list[str]] = [[] for _ in range(len(df))]
    def add(mask: pd.Series, message: str) -> None:
        for i in df.index[mask.fillna(True)]:
            reasons[df.index.get_loc(i)].append(message)

    add(df["order_id"].isna(), "invalid order_id")
    add(df["order_date_parsed"].isna(), "invalid order_date")
    add(df["region"].isna() | (df["region"] == ""), "missing region")
    add(df["product"].isna() | (df["product"] == ""), "missing product")
    add(df["quantity"].isna() | (df["quantity"] <= 0), "quantity must be positive")
    add(df["unit_price"].isna() | (df["unit_price"] < 0), "invalid unit_price")
    add((df["discount_pct"] < 0) | (df["discount_pct"] > 100), "discount_pct out of range")
    add(df["customer_segment"].isna() | (df["customer_segment"] == ""), "missing customer_segment")
    add(~df["status"].isin(["Completed", "Cancelled"]), "invalid status")

    df["rejection_reason"] = ["; ".join(r) for r in reasons]
    invalid = df[df["rejection_reason"] != ""].copy()

    valid = df[df["rejection_reason"] == ""].copy()
    duplicate_mask = valid.duplicated(subset=["order_id"], keep="first")
    duplicates = valid[duplicate_mask].copy()
    if not duplicates.empty:
        duplicates["rejection_reason"] = "duplicate order_id"
        invalid = pd.concat([invalid, duplicates], ignore_index=True)
    valid = valid[~duplicate_mask].copy()

    valid["order_id"] = valid["order_id"].astype(int)
    valid["quantity"] = valid["quantity"].astype(int)
    valid["order_date"] = valid["order_date_parsed"].dt.date.astype(str)
    valid["gross_revenue"] = (valid["quantity"] * valid["unit_price"]).round(2)
    valid["discount_amount"] = (valid["gross_revenue"] * valid["discount_pct"] / 100).round(2)
    valid["net_revenue"] = (valid["gross_revenue"] - valid["discount_amount"]).round(2)

    clean_columns = [
        "order_id", "order_date", "region", "product", "quantity", "unit_price",
        "discount_pct", "gross_revenue", "discount_amount", "net_revenue",
        "customer_segment", "status",
    ]
    clean = valid[clean_columns].sort_values(["order_date", "order_id"]).reset_index(drop=True)
    rejected = (invalid[["_source_row", *REQUIRED_COLUMNS, "rejection_reason"]]
                .rename(columns={"_source_row": "source_row"})
                .sort_values("source_row"))
    return clean, rejected.reset_index(drop=True)


def load_to_sqlite(clean: pd.DataFrame, rejected: pd.DataFrame, db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            DROP TABLE IF EXISTS clean_sales;
            DROP TABLE IF EXISTS rejected_rows;
            CREATE TABLE clean_sales (
                order_id INTEGER PRIMARY KEY,
                order_date TEXT NOT NULL,
                region TEXT NOT NULL,
                product TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                unit_price REAL NOT NULL CHECK (unit_price >= 0),
                discount_pct REAL NOT NULL CHECK (discount_pct BETWEEN 0 AND 100),
                gross_revenue REAL NOT NULL,
                discount_amount REAL NOT NULL,
                net_revenue REAL NOT NULL,
                customer_segment TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('Completed', 'Cancelled'))
            );
            CREATE TABLE rejected_rows (
                source_row INTEGER,
                order_id TEXT, order_date TEXT, region TEXT, product TEXT,
                quantity TEXT, unit_price TEXT, discount_pct TEXT,
                customer_segment TEXT, status TEXT, rejection_reason TEXT
            );
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_at_utc TEXT NOT NULL,
                clean_rows INTEGER NOT NULL,
                rejected_rows INTEGER NOT NULL
            );
            CREATE INDEX idx_clean_sales_date ON clean_sales(order_date);
            CREATE INDEX idx_clean_sales_region ON clean_sales(region);
            CREATE INDEX idx_clean_sales_product ON clean_sales(product);
        """)
        clean.to_sql("clean_sales", conn, if_exists="append", index=False)
        rejected.to_sql("rejected_rows", conn, if_exists="append", index=False)
        conn.execute(
            "INSERT INTO pipeline_runs (run_at_utc, clean_rows, rejected_rows) VALUES (?, ?, ?)",
            (datetime.now(timezone.utc).isoformat(), len(clean), len(rejected)),
        )


def export_analysis(db_path: Path, output_dir: Path) -> dict[str, pd.DataFrame]:
    output_dir.mkdir(parents=True, exist_ok=True)
    queries = {
        "summary_by_region": """
            SELECT region, COUNT(*) AS completed_orders, SUM(quantity) AS units_sold,
                   ROUND(SUM(net_revenue), 2) AS net_revenue
            FROM clean_sales WHERE status = 'Completed'
            GROUP BY region ORDER BY net_revenue DESC
        """,
        "summary_by_product": """
            SELECT product, COUNT(*) AS completed_orders, SUM(quantity) AS units_sold,
                   ROUND(SUM(net_revenue), 2) AS net_revenue
            FROM clean_sales WHERE status = 'Completed'
            GROUP BY product ORDER BY net_revenue DESC
        """,
        "monthly_revenue": """
            SELECT substr(order_date, 1, 7) AS month, COUNT(*) AS completed_orders,
                   SUM(quantity) AS units_sold, ROUND(SUM(net_revenue), 2) AS net_revenue
            FROM clean_sales WHERE status = 'Completed'
            GROUP BY month ORDER BY month
        """,
    }
    results = {}
    with sqlite3.connect(db_path) as conn:
        for name, query in queries.items():
            frame = pd.read_sql_query(query, conn)
            frame.to_csv(output_dir / f"{name}.csv", index=False)
            results[name] = frame
    return results


def write_report(clean: pd.DataFrame, rejected: pd.DataFrame,
                 summaries: dict[str, pd.DataFrame], output_dir: Path) -> Path:
    completed = clean[clean["status"] == "Completed"]
    top_region = summaries["summary_by_region"].iloc[0]
    top_product = summaries["summary_by_product"].iloc[0]
    report = f"""# Demo Sales ETL Report

> Sample/demo data only. These figures describe the supplied sample file, not a real business.

## Pipeline result

- Clean rows loaded: {len(clean)}
- Rejected/quarantined rows: {len(rejected)}
- Completed orders in clean data: {len(completed)}
- Cancelled orders retained for audit: {(clean['status'] == 'Cancelled').sum()}
- Completed net revenue in sample: ${completed['net_revenue'].sum():,.2f}

## Sample-data observations

- Highest-revenue region: {top_region['region']} (${top_region['net_revenue']:,.2f}).
- Highest-revenue product: {top_product['product']} (${top_product['net_revenue']:,.2f}).
- Rejected rows are preserved with reasons instead of being silently dropped.

## Outputs

- `clean_sales.csv`
- `rejected_rows.csv`
- `summary_by_region.csv`
- `summary_by_product.csv`
- `monthly_revenue.csv`
- SQLite database: `data/sales.db`
"""
    path = output_dir / "report.md"
    path.write_text(report)
    return path


def run(input_path: Path, db_path: Path, output_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    raw = pd.read_csv(input_path, dtype="string", keep_default_na=False)
    # Empty strings should be treated as missing during validation.
    raw = raw.replace("", pd.NA)
    clean, rejected = clean_sales(raw)
    output_dir.mkdir(parents=True, exist_ok=True)
    clean.to_csv(output_dir / "clean_sales.csv", index=False)
    rejected.to_csv(output_dir / "rejected_rows.csv", index=False)
    load_to_sqlite(clean, rejected, db_path)
    summaries = export_analysis(db_path, output_dir)
    write_report(clean, rejected, summaries, output_dir)
    return clean, rejected


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the demo sales ETL pipeline")
    parser.add_argument("--input", type=Path, default=PROJECT_ROOT / "data" / "raw_sales.csv")
    parser.add_argument("--db", type=Path, default=PROJECT_ROOT / "data" / "sales.db")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "output")
    args = parser.parse_args()
    clean, rejected = run(args.input, args.db, args.output_dir)
    print(f"ETL complete: {len(clean)} clean rows, {len(rejected)} rejected rows")
    print(f"Database: {args.db}")
    print(f"Report: {args.output_dir / 'report.md'}")


if __name__ == "__main__":
    main()
