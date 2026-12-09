"""Daily sales ETL.

extract_orders -> clean_orders -> check_quality -> aggregate_daily -> load_warehouse

Reads raw orders from a CSV, cleans them, stops the run if too many rows are
invalid, builds a daily summary per region and upserts it into SQLite.
The business logic lives in ``include/etl/sales.py``; this file only
orchestrates it.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

MAX_REJECTED_RATIO = 0.20


@dag(
    dag_id="etl_sales_daily",
    description="Daily sales ETL: CSV -> clean -> quality check -> SQLite",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "jtesotelo",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["etl", "portfolio"],
    doc_md=__doc__,
)
def etl_sales_daily():
    @task
    def extract_orders() -> list[dict]:
        from include.etl import sales

        rows = sales.extract()
        print(f"Extracted {len(rows)} raw rows from {sales.SOURCE_CSV.name}")
        return rows

    @task
    def clean_orders(rows: list[dict]) -> dict:
        from include.etl import sales

        orders, rejected = sales.clean(rows)
        print(f"Valid orders: {len(orders)} | rejected rows: {rejected}")
        return {"orders": orders, "rejected": rejected, "total": len(rows)}

    @task
    def check_quality(result: dict) -> list[dict]:
        ratio = result["rejected"] / result["total"] if result["total"] else 1.0
        print(f"Rejected ratio: {ratio:.1%} (limit {MAX_REJECTED_RATIO:.0%})")
        if ratio > MAX_REJECTED_RATIO:
            raise ValueError(
                f"Data quality check failed: {ratio:.1%} of rows were rejected"
            )
        return result["orders"]

    @task
    def aggregate_daily(orders: list[dict]) -> list[dict]:
        from include.etl import sales

        daily = sales.aggregate_daily(orders)
        print(f"Built {len(daily)} daily/region rows")
        return daily

    @task
    def load_warehouse(daily: list[dict]) -> int:
        from include.etl import sales

        loaded = sales.load(daily)
        print(f"Upserted {loaded} rows into {sales.WAREHOUSE_DB}")
        return loaded

    load_warehouse(aggregate_daily(check_quality(clean_orders(extract_orders()))))


etl_sales_daily()
