"""Sales ETL: reusable extract / transform / load functions.

This module knows nothing about Airflow, so it can be tested and reused on its
own. The DAG in ``dags/etl_sales_daily.py`` only orchestrates these steps.
"""

from __future__ import annotations

import csv
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
SOURCE_CSV = DATA_DIR / "sample" / "sales_orders.csv"
WAREHOUSE_DB = DATA_DIR / "warehouse.db"


def extract(source: Path = SOURCE_CSV) -> list[dict]:
    """Read the raw orders exactly as they come in the CSV."""
    with open(source, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def clean(rows: list[dict]) -> tuple[list[dict], int]:
    """Normalize fields and drop invalid or duplicated orders.

    Returns the valid orders and how many rows were rejected.
    """
    valid: list[dict] = []
    seen: set[str] = set()
    for row in rows:
        order_id = (row.get("order_id") or "").strip()
        if not order_id or order_id in seen:
            continue
        try:
            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])
        except (KeyError, TypeError, ValueError):
            continue
        if quantity <= 0 or unit_price < 0:
            continue
        seen.add(order_id)
        valid.append(
            {
                "order_id": int(order_id),
                "order_date": row["order_date"].strip(),
                "region": row["region"].strip().title(),
                "product_code": row["product_code"].strip(),
                "quantity": quantity,
                "unit_price": unit_price,
                "amount": round(quantity * unit_price, 2),
            }
        )
    return valid, len(rows) - len(valid)


def aggregate_daily(orders: list[dict]) -> list[dict]:
    """Daily sales per region: number of orders, units and revenue."""
    totals: dict[tuple[str, str], dict] = defaultdict(
        lambda: {"orders": 0, "units": 0, "revenue": 0.0}
    )
    for o in orders:
        t = totals[(o["order_date"], o["region"])]
        t["orders"] += 1
        t["units"] += o["quantity"]
        t["revenue"] += o["amount"]
    return [
        {"sales_date": d, "region": r, **{**t, "revenue": round(t["revenue"], 2)}}
        for (d, r), t in sorted(totals.items())
    ]


def load(daily: list[dict], db_path: Path = WAREHOUSE_DB) -> int:
    """Upsert the daily summary into SQLite. Safe to re-run (idempotent)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_sales (
                sales_date TEXT NOT NULL,
                region     TEXT NOT NULL,
                orders     INTEGER NOT NULL,
                units      INTEGER NOT NULL,
                revenue    REAL NOT NULL,
                PRIMARY KEY (sales_date, region)
            )
            """
        )
        conn.executemany(
            """
            INSERT INTO daily_sales (sales_date, region, orders, units, revenue)
            VALUES (:sales_date, :region, :orders, :units, :revenue)
            ON CONFLICT (sales_date, region) DO UPDATE SET
                orders = excluded.orders,
                units = excluded.units,
                revenue = excluded.revenue
            """,
            daily,
        )
    return len(daily)
