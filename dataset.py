"""
Synthetic e-commerce and ETL pipeline observability dataset for DE Arena.
Initializes an in-memory DuckDB instance with four core tables:
- users (Dimension table, including an active user with zero orders for anti-join reconciliation)
- orders (Fact table with nullable discount_usd and multiple orders per user)
- web_events (Clickstream event log with JSON payloads)
- pipeline_runs (ETL orchestration observability log with date gaps)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

import duckdb
import pandas as pd


def get_seed_data() -> Dict[str, List[Dict[str, Any]]]:
    """Return deterministic synthetic data for all four tables."""
    users = [
        {
            "user_id": 101,
            "email": "alice@acme.io",
            "country": "US",
            "signup_tier": "enterprise",
            "created_at": "2026-01-05 09:00:00",
            "is_active": True,
        },
        {
            "user_id": 102,
            "email": "bob@globex.com",
            "country": "US",
            "signup_tier": "pro",
            "created_at": "2026-01-08 14:30:00",
            "is_active": True,
        },
        {
            "user_id": 103,
            "email": "chloe@initech.org",
            "country": "GB",
            "signup_tier": "enterprise",
            "created_at": "2026-01-12 11:15:00",
            "is_active": True,
        },
        {
            "user_id": 104,
            "email": "diego@soylent.co",
            "country": "CA",
            "signup_tier": "free",
            "created_at": "2026-01-15 16:45:00",
            "is_active": False,
        },
        {
            "user_id": 105,
            "email": "elena@umbrella.de",
            "country": "DE",
            "signup_tier": "pro",
            "created_at": "2026-01-20 08:20:00",
            "is_active": True,
        },
        {
            "user_id": 106,
            "email": "farah@stark.uk",
            "country": "GB",
            "signup_tier": "enterprise",
            "created_at": "2026-01-25 19:10:00",
            "is_active": True,
        },
        {
            "user_id": 107,
            "email": "grace@cyberdyne.io",
            "country": "US",
            "signup_tier": "enterprise",
            "created_at": "2026-01-28 10:00:00",
            "is_active": True,
        },
    ]

    orders = [
        {
            "order_id": 5001,
            "user_id": 101,
            "status": "PAID",
            "amount_usd": 1200.00,
            "discount_usd": 100.00,
            "ordered_at": "2026-02-01 10:00:00",
            "updated_at": "2026-02-01 10:05:00",
        },
        {
            "order_id": 5002,
            "user_id": 101,
            "status": "SHIPPED",
            "amount_usd": 2400.00,
            "discount_usd": 200.00,
            "ordered_at": "2026-02-10 12:30:00",
            "updated_at": "2026-02-11 09:00:00",
        },
        {
            "order_id": 5003,
            "user_id": 102,
            "status": "PAID",
            "amount_usd": 450.00,
            "discount_usd": 0.00,
            "ordered_at": "2026-02-03 15:20:00",
            "updated_at": "2026-02-03 15:25:00",
        },
        {
            "order_id": 5004,
            "user_id": 102,
            "status": "CANCELLED",
            "amount_usd": 300.00,
            "discount_usd": None,  # Intentional NULL to test SQL/Pandas NULL aggregation gotchas
            "ordered_at": "2026-02-07 11:00:00",
            "updated_at": "2026-02-07 12:00:00",
        },
        {
            "order_id": 5005,
            "user_id": 103,
            "status": "PAID",
            "amount_usd": 1800.00,
            "discount_usd": 150.00,
            "ordered_at": "2026-02-05 09:15:00",
            "updated_at": "2026-02-05 09:20:00",
        },
        {
            "order_id": 5006,
            "user_id": 104,
            "status": "REFUNDED",
            "amount_usd": 95.00,
            "discount_usd": 5.00,
            "ordered_at": "2026-02-06 17:40:00",
            "updated_at": "2026-02-08 10:00:00",
        },
        {
            "order_id": 5007,
            "user_id": 105,
            "status": "SHIPPED",
            "amount_usd": 620.00,
            "discount_usd": 20.00,
            "ordered_at": "2026-02-11 13:10:00",
            "updated_at": "2026-02-12 08:30:00",
        },
        {
            "order_id": 5008,
            "user_id": 106,
            "status": "PAID",
            "amount_usd": 3100.00,
            "discount_usd": 100.00,
            "ordered_at": "2026-02-14 16:00:00",
            "updated_at": "2026-02-14 16:05:00",
        },
        {
            "order_id": 5009,
            "user_id": 106,
            "status": "SHIPPED",
            "amount_usd": 950.00,
            "discount_usd": 50.00,
            "ordered_at": "2026-02-18 11:00:00",
            "updated_at": "2026-02-19 07:45:00",
        },
    ]

    web_events = [
        {
            "event_id": 9001,
            "user_id": 101,
            "event_type": "page_view",
            "page_url": "/pricing",
            "payload_json": json.dumps(
                {"device": "desktop", "latency_ms": 110, "is_test": False}
            ),
            "event_ts": "2026-02-01 09:40:00",
        },
        {
            "event_id": 9002,
            "user_id": 101,
            "event_type": "add_to_cart",
            "page_url": "/checkout",
            "payload_json": json.dumps(
                {"device": "desktop", "latency_ms": 145, "is_test": False}
            ),
            "event_ts": "2026-02-01 09:52:00",
        },
        {
            "event_id": 9003,
            "user_id": 101,
            "event_type": "purchase",
            "page_url": "/confirm",
            "payload_json": json.dumps(
                {"device": "desktop", "latency_ms": 210, "is_test": False}
            ),
            "event_ts": "2026-02-01 10:00:00",
        },
        {
            "event_id": 9004,
            "user_id": 101,
            "event_type": "page_view",
            "page_url": "/dashboard",
            "payload_json": json.dumps(
                {"device": "mobile", "latency_ms": 180, "is_test": False}
            ),
            "event_ts": "2026-02-01 11:15:00",
        },
        {
            "event_id": 9005,
            "user_id": 102,
            "event_type": "page_view",
            "page_url": "/home",
            "payload_json": json.dumps(
                {"device": "mobile", "latency_ms": 95, "is_test": False}
            ),
            "event_ts": "2026-02-03 15:00:00",
        },
        {
            "event_id": 9006,
            "user_id": 102,
            "event_type": "purchase",
            "page_url": "/confirm",
            "payload_json": json.dumps(
                {"device": "mobile", "latency_ms": 230, "is_test": False}
            ),
            "event_ts": "2026-02-03 15:20:00",
        },
        {
            "event_id": 9007,
            "user_id": 102,
            "event_type": "page_view",
            "page_url": "/settings",
            "payload_json": json.dumps(
                {"device": "desktop", "latency_ms": 88, "is_test": True}
            ),
            "event_ts": "2026-02-03 16:05:00",
        },
        {
            "event_id": 9008,
            "user_id": 103,
            "event_type": "page_view",
            "page_url": "/enterprise",
            "payload_json": json.dumps(
                {"device": "desktop", "latency_ms": 130, "is_test": False}
            ),
            "event_ts": "2026-02-05 09:00:00",
        },
    ]

    # Note: 2026-02-03 has FAILED status and 2026-02-06 is missing completely to test SLA gap detection
    pipeline_runs = [
        {
            "run_id": "run_20260201_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-01",
            "status": "SUCCESS",
            "rows_processed": 14500,
            "duration_sec": 42.5,
            "updated_at": "2026-02-01 01:05:00",
        },
        {
            "run_id": "run_20260202_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-02",
            "status": "SUCCESS",
            "rows_processed": 15200,
            "duration_sec": 45.0,
            "updated_at": "2026-02-02 01:06:00",
        },
        {
            "run_id": "run_20260203_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-03",
            "status": "FAILED",
            "rows_processed": 0,
            "duration_sec": 12.1,
            "updated_at": "2026-02-03 01:02:00",
        },
        {
            "run_id": "run_20260204_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-04",
            "status": "SUCCESS",
            "rows_processed": 29800,
            "duration_sec": 78.4,
            "updated_at": "2026-02-04 01:10:00",
        },
        {
            "run_id": "run_20260205_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-05",
            "status": "SUCCESS",
            "rows_processed": 16100,
            "duration_sec": 47.2,
            "updated_at": "2026-02-05 01:05:00",
        },
        {
            "run_id": "run_20260207_01",
            "dag_id": "etl_orders_daily",
            "execution_date": "2026-02-07",
            "status": "SUCCESS",
            "rows_processed": 31000,
            "duration_sec": 82.0,
            "updated_at": "2026-02-07 01:08:00",
        },
    ]

    return {
        "users": users,
        "orders": orders,
        "web_events": web_events,
        "pipeline_runs": pipeline_runs,
    }


def init_duckdb() -> duckdb.DuckDBPyConnection:
    """Create and populate a fresh in-memory DuckDB connection."""
    con = duckdb.connect(database=":memory:")
    data = get_seed_data()

    con.execute("""
        CREATE TABLE users (
            user_id INTEGER PRIMARY KEY,
            email VARCHAR,
            country VARCHAR,
            signup_tier VARCHAR,
            created_at TIMESTAMP,
            is_active BOOLEAN
        );
    """)
    con.execute("""
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            user_id INTEGER,
            status VARCHAR,
            amount_usd DOUBLE,
            discount_usd DOUBLE,
            ordered_at TIMESTAMP,
            updated_at TIMESTAMP
        );
    """)
    con.execute("""
        CREATE TABLE web_events (
            event_id INTEGER PRIMARY KEY,
            user_id INTEGER,
            event_type VARCHAR,
            page_url VARCHAR,
            payload_json VARCHAR,
            event_ts TIMESTAMP
        );
    """)
    con.execute("""
        CREATE TABLE pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            dag_id VARCHAR,
            execution_date DATE,
            status VARCHAR,
            rows_processed INTEGER,
            duration_sec DOUBLE,
            updated_at TIMESTAMP
        );
    """)

    for table_name, records in data.items():
        df = pd.DataFrame(records)
        con.register(f"tmp_{table_name}", df)
        con.execute(f"INSERT INTO {table_name} SELECT * FROM tmp_{table_name}")
        con.unregister(f"tmp_{table_name}")

    return con


def export_sample_dataset(output_path: str | Path = "sample_challenge_dataset.json") -> Path:
    """Export the synthetic challenge dataset to a JSON file for reference."""
    path = Path(output_path)
    path.write_text(json.dumps(get_seed_data(), indent=2), encoding="utf-8")
    return path


TABLE_METADATA: Dict[str, Dict[str, str]] = {
    "users": {
        "grain": "One row per registered customer account (`user_id`).",
        "role": "Dimension Table (`dim_users`)",
        "description": "Customer attributes including country, subscription tier, and active status (`user_id=107` has 0 orders).",
    },
    "orders": {
        "grain": "One row per e-commerce order (`order_id`).",
        "role": "Fact Table (`fct_orders`)",
        "description": "Transactional order records with gross amount, nullable discount (`order_id=5004`), lifecycle status, and timestamps.",
    },
    "web_events": {
        "grain": "One row per raw clickstream event (`event_id`).",
        "role": "Event Stream Table (`raw_web_events`)",
        "description": "Browser/mobile telemetry logs containing semi-structured JSON payloads and event timestamps.",
    },
    "pipeline_runs": {
        "grain": "One row per DAG execution attempt (`run_id`).",
        "role": "Observability Metadata (`meta_pipeline_runs`)",
        "description": "Audit log of daily batch ETL executions, row counts, durations, and SLA status.",
    },
}


if __name__ == "__main__":
    out = export_sample_dataset()
    print(f"Exported sample dataset to {out.resolve()}")
