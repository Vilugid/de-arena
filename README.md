# ⚡ DE Arena: SQL & Python for Data Engineering

An interactive, single-workspace learning playground built with **Streamlit**, **DuckDB**, **Pandas**, and **Pygments**. Practice production-grade SQL and Python data engineering patterns against an in-memory e-commerce & ETL observability database (`users`, `orders`, `web_events`, `pipeline_runs`).

## 📚 Curriculum (4 Tracks + 3-Stage Capstone)

1. **Track 1: SQL Foundations to Advanced** — `GROUP BY`/`HAVING` & `NULL` gotchas, Left Anti-Joins for reconciliation, Window Functions (`LAG`, `DENSE_RANK`, running totals), and Bronze-to-Silver `QUALIFY` deduplication.
2. **Track 2: Python for Data Engineering** — $O(1)$ dict/set reconciliation & generators, vectorized Pandas cleaning/date parsing, micro-batch chunking + `@with_retry` exponential backoff decorator, and idempotent upserts.
3. **Track 3: Advanced Analytical & Warehouse SQL** — Star schema dimensional joins, clickstream sessionization with `LAG()`, and `WITH RECURSIVE` date spines for SLA gap detection.
4. **Track 4: Streaming, API Ingestion & Data Quality** — Nested JSON webhook flattening and cursor-based API pagination with cycle detection.
5. **Track 5: 🏆 Capstone Project — End-to-End Lakehouse ETL** —
   - **Stage 1 (`CAP-PY-01`)**: Bronze → Silver CDC Cleaning & Data Quality Quarantine (`VALID` vs `QUARANTINED`).
   - **Stage 2 (`CAP-SQL-02`)**: Silver → Gold Customer 360 Mart (`mart_customer_360` multi-CTE fan-out-safe SQL).
   - **Stage 3 (`CAP-PY-03`)**: End-to-End Idempotent Python + DuckDB Lakehouse Orchestrator & 7-Day SLA Audit.

## 🚀 Quickstart

```bash
python -m venv .venv
# Windows
.venv\Scripts\pip install -r requirements.txt
.venv\Scripts\streamlit run app.py

# macOS / Linux
.venv/bin/pip install -r requirements.txt
.venv/bin/streamlit run app.py
```

## 🧪 Run Automated Self-Tests

```bash
.venv\Scripts\python verifier.py
```
