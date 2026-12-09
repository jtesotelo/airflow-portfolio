"""Unit tests for the sales ETL logic (no Airflow needed)."""

import sqlite3

from include.etl import sales


def test_extract_reads_sample_csv():
    rows = sales.extract()
    assert len(rows) > 0
    assert {"order_id", "quantity", "unit_price", "region"} <= rows[0].keys()


def test_clean_drops_invalid_and_duplicate_rows():
    rows = [
        {"order_id": "1", "order_date": "2026-11-01", "region": "  norte ",
         "product_code": "P-1", "quantity": "2", "unit_price": "10.5"},
        {"order_id": "1", "order_date": "2026-11-01", "region": "Norte",
         "product_code": "P-1", "quantity": "2", "unit_price": "10.5"},   # duplicate
        {"order_id": "2", "order_date": "2026-11-01", "region": "Sur",
         "product_code": "P-1", "quantity": "", "unit_price": "10"},      # no quantity
        {"order_id": "3", "order_date": "2026-11-01", "region": "Sur",
         "product_code": "P-1", "quantity": "1", "unit_price": "abc"},    # bad price
        {"order_id": "4", "order_date": "2026-11-01", "region": "Sur",
         "product_code": "P-1", "quantity": "-2", "unit_price": "10"},    # negative
    ]
    orders, rejected = sales.clean(rows)
    assert rejected == 4
    assert orders == [{"order_id": 1, "order_date": "2026-11-01", "region": "Norte",
                       "product_code": "P-1", "quantity": 2, "unit_price": 10.5,
                       "amount": 21.0}]


def test_aggregate_daily_groups_by_date_and_region():
    orders = [
        {"order_date": "2026-11-01", "region": "Sur", "quantity": 2, "amount": 20.0},
        {"order_date": "2026-11-01", "region": "Sur", "quantity": 1, "amount": 5.5},
        {"order_date": "2026-11-02", "region": "Norte", "quantity": 3, "amount": 30.0},
    ]
    assert sales.aggregate_daily(orders) == [
        {"sales_date": "2026-11-01", "region": "Sur", "orders": 2, "units": 3, "revenue": 25.5},
        {"sales_date": "2026-11-02", "region": "Norte", "orders": 1, "units": 3, "revenue": 30.0},
    ]


def test_load_is_idempotent(tmp_path):
    db = tmp_path / "wh.db"
    daily = [{"sales_date": "2026-11-01", "region": "Sur", "orders": 2, "units": 3, "revenue": 25.5}]
    sales.load(daily, db)
    sales.load(daily, db)  # re-running the same day must not duplicate rows
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*), SUM(revenue) FROM daily_sales").fetchone() == (1, 25.5)


def test_full_pipeline_on_sample_data(tmp_path):
    orders, rejected = sales.clean(sales.extract())
    assert 0 < rejected / (len(orders) + rejected) <= 0.20  # passes the DAG quality gate
    assert sales.load(sales.aggregate_daily(orders), tmp_path / "wh.db") > 0
