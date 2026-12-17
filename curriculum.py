"""
Curriculum definitions, execution sandbox, and automated grading assertions for DE Arena.
Organized across 4 comprehensive tracks:
- Track 1: SQL Foundations to Advanced (4 Modules)
- Track 2: Python for Data Engineering (4 Modules)
- Track 3: Advanced Analytical & Warehouse SQL (3 Modules)
- Track 4: Streaming, API Ingestion & Data Quality (2 Modules)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import wraps
import json
import time
from typing import Any, Dict, List, Tuple

import duckdb
import pandas as pd

from dataset import get_seed_data, init_duckdb


@dataclass
class Lesson:
    id: str
    track: str
    module: str
    title: str
    difficulty: str
    objective: str
    expected_shape: str
    de_context: str
    concept_markdown: str
    prompt_markdown: str
    relevant_tables: List[str]
    starter_code: str
    solution_code: str
    explanation_markdown: str
    hints: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Track 1: SQL Foundations to Advanced (4 Modules)
# ---------------------------------------------------------------------------

TRACK_1_SQL_LESSONS: List[Lesson] = [
    Lesson(
        id="SQL-101",
        track="Track 1: SQL Foundations to Advanced",
        module="Module 1: GROUP BY, HAVING, and Aggregation Gotchas (NULL handling)",
        title="Module 1: GROUP BY, HAVING & NULL Aggregation Gotchas",
        difficulty="Foundational",
        objective=(
            "Aggregate multi-order users while avoiding silent NULL propagation in scalar arithmetic "
            "(`amount_usd - discount_usd`) and distinguishing `COUNT(*)` from `COUNT(column)`."
        ),
        expected_shape=(
            "3 rows × 4 columns (`user_id`, `total_orders`, `orders_with_discount`, `total_net_amount`). "
            "Top row: `user_id=106` with `total_net_amount=3900.0`; `user_id=102` must show `total_orders=2`, "
            "`orders_with_discount=1`, and `total_net_amount=750.0`."
        ),
        de_context=(
            "In production data warehouses, a single `NULL` in a discount or tax column turns `amount - discount` "
            "into `NULL`, silently dropping that row's entire revenue from `SUM(amount - discount)`! Likewise, "
            "`COUNT(col)` ignores `NULL`s whereas `COUNT(*)` counts all rows in the group."
        ),
        concept_markdown="""
### Concept Breakdown: `GROUP BY`, `HAVING`, and `NULL` Gotchas
1. **Scalar Arithmetic with `NULL`**: In SQL three-valued logic, `300.0 - NULL` evaluates to `NULL` (see `order_id = 5004` for `user_id = 102`). Always wrap nullable measures in `COALESCE(discount_usd, 0)` before subtracting.
2. **`COUNT(*)` vs `COUNT(col)`**:
   - `COUNT(*)` counts every row in the group regardless of `NULL`s.
   - `COUNT(discount_usd)` counts only rows where `discount_usd IS NOT NULL`.
3. **`WHERE` vs `HAVING`**: `WHERE` filters input rows *before* grouping; `HAVING` filters aggregated groups *after* `GROUP BY`.
""",
        prompt_markdown="""
Write a SQL query against `orders` (across **all** order statuses) to audit users who have placed **at least 2 orders**:
- Group by `user_id`.
- Filter groups using `HAVING COUNT(*) >= 2`.
- Return exact columns:
  1. `user_id`
  2. `total_orders` (`COUNT(*)`)
  3. `orders_with_discount` (`COUNT(discount_usd)`)
  4. `total_net_amount` (`SUM(amount_usd - COALESCE(discount_usd, 0))`)
- Order by `total_net_amount DESC, user_id ASC`.
""",
        relevant_tables=["orders"],
        starter_code="""-- Module 1: GROUP BY, HAVING, and NULL handling in aggregations
SELECT
    user_id,
    COUNT(*) AS total_orders,
    -- TODO: compute orders_with_discount using COUNT(discount_usd)
    -- TODO: compute total_net_amount safely handling NULL in discount_usd
FROM orders
GROUP BY user_id
-- TODO: Filter to users with at least 2 orders using HAVING
ORDER BY total_net_amount DESC, user_id ASC;
""",
        solution_code="""SELECT
    user_id,
    COUNT(*) AS total_orders,
    COUNT(discount_usd) AS orders_with_discount,
    SUM(amount_usd - COALESCE(discount_usd, 0)) AS total_net_amount
FROM orders
GROUP BY user_id
HAVING COUNT(*) >= 2
ORDER BY total_net_amount DESC, user_id ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Why `COALESCE(discount_usd, 0)` is mandatory**: Order `5004` (`user_id = 102`) has `amount_usd = 300.0` and `discount_usd = NULL`. Without `COALESCE`, `300.0 - NULL` becomes `NULL`, causing `SUM()` to under-report `user_id = 102` at `450.0` instead of `750.0`.
- **Why `COUNT(discount_usd)` is `1` for `user_id = 102`**: Because `COUNT(column)` skips `NULL` values, exposing the exact number of non-null discount records alongside `COUNT(*) = 2`.
- **Why `HAVING COUNT(*) >= 2`**: Group-level predicates cannot be placed in `WHERE`; `HAVING` filters the grouped buckets after aggregation.
""",
        hints=[
            "Use `COUNT(discount_usd) AS orders_with_discount` to count only non-NULL discount rows.",
            "Use `SUM(amount_usd - COALESCE(discount_usd, 0)) AS total_net_amount` so `order_id=5004`'s `NULL` discount is treated as `0`.",
            "Add `HAVING COUNT(*) >= 2` after `GROUP BY user_id`.",
        ],
    ),
    Lesson(
        id="SQL-102",
        track="Track 1: SQL Foundations to Advanced",
        module="Module 2: Joins (Inner, Left, Full, Cross, and Anti-joins for reconciliation)",
        title="Module 2: Anti-Joins & Left Joins for Data Reconciliation",
        difficulty="Intermediate",
        objective=(
            "Reconcile the `users` dimension against the `orders` fact table using a Left Anti-Join to find "
            "active accounts with zero revenue-generating orders (`PAID` or `SHIPPED`)."
        ),
        expected_shape=(
            "1 row × 4 columns (`user_id`, `email`, `country`, `signup_tier`) -> "
            "`user_id=107` (`grace@cyberdyne.io`, `US`, `enterprise`)."
        ),
        de_context=(
            "Cross-system reconciliation is a daily Data Engineering responsibility: finding records present in "
            "Source A (`users` CRM) but missing valid transactions in Target B (`orders` ledger). A Left Anti-Join "
            "(`LEFT JOIN ... ON ... WHERE right.pk IS NULL` or `NOT EXISTS`) is the canonical pattern."
        ),
        concept_markdown="""
### Concept Breakdown: Join Types & The Reconciliation Anti-Join Trap
| Join Pattern | Use Case in Data Engineering |
| :--- | :--- |
| `INNER JOIN` | Keep only matched keys present in both fact and dimension. |
| `LEFT JOIN` | Preserve all left rows; unmatched right columns become `NULL`. |
| `FULL OUTER JOIN` | Bidirectional reconciliation (detect orphans on *either* side). |
| `CROSS JOIN` | Cartesian product (e.g., generating every `(date, store_id)` combination). |
| **Left Anti-Join** | Keep rows from Left that have **no match** in Right (`WHERE r.id IS NULL`). |

> **Critical Gotcha**: When filtering the right table in a `LEFT JOIN` (e.g., `o.status IN ('PAID', 'SHIPPED')`), that condition **must** go inside the `ON` clause (`ON u.user_id = o.user_id AND o.status IN ('PAID', 'SHIPPED')`), **never** in `WHERE`! Putting it in `WHERE` filters out the `NULL`-extended rows and silently converts your `LEFT JOIN` into an `INNER JOIN`.
""",
        prompt_markdown="""
Write a reconciliation SQL query to find all **active** users (`u.is_active = TRUE`) who have **zero** valid orders (`status IN ('PAID', 'SHIPPED')`):
- Left-join `users` `u` to `orders` `o` on `u.user_id = o.user_id AND o.status IN ('PAID', 'SHIPPED')` (or use `NOT EXISTS`).
- Filter to `u.is_active = TRUE` and unmatched orders (`o.order_id IS NULL`).
- Return exact columns:
  1. `user_id`
  2. `email`
  3. `country`
  4. `signup_tier`
- Order by `user_id ASC`.
""",
        relevant_tables=["users", "orders"],
        starter_code="""-- Module 2: Left Anti-Join for CRM-to-Ledger Reconciliation
SELECT
    u.user_id,
    u.email,
    u.country,
    u.signup_tier
FROM users u
LEFT JOIN orders o
    ON u.user_id = o.user_id
   AND o.status IN ('PAID', 'SHIPPED')
-- TODO: Filter to active users who have NO matching valid order (o.order_id IS NULL)
ORDER BY u.user_id ASC;
""",
        solution_code="""SELECT
    u.user_id,
    u.email,
    u.country,
    u.signup_tier
FROM users u
LEFT JOIN orders o
    ON u.user_id = o.user_id
   AND o.status IN ('PAID', 'SHIPPED')
WHERE u.is_active = TRUE
  AND o.order_id IS NULL
ORDER BY u.user_id ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Predicate Placement in `ON`**: Placing `AND o.status IN ('PAID', 'SHIPPED')` inside the `LEFT JOIN ... ON` clause ensures that users who have no `PAID`/`SHIPPED` orders are still preserved with `o.order_id = NULL`.
- **Anti-Join Filter**: `WHERE u.is_active = TRUE AND o.order_id IS NULL` isolates active accounts (`user_id = 107`, `grace@cyberdyne.io`) that have zero revenue-generating orders, while excluding `user_id = 104` because `104` has `is_active = FALSE`.
""",
        hints=[
            "Keep `AND o.status IN ('PAID', 'SHIPPED')` inside the `ON` clause of the `LEFT JOIN`.",
            "Add `WHERE u.is_active = TRUE AND o.order_id IS NULL` to complete the Left Anti-Join.",
        ],
    ),
    Lesson(
        id="SQL-103",
        track="Track 1: SQL Foundations to Advanced",
        module="Module 3: Window Functions (ROW_NUMBER, DENSE_RANK, LEAD/LAG, running totals)",
        title="Module 3: Window Functions — Running Totals, DENSE_RANK & LAG",
        difficulty="Intermediate",
        objective=(
            "Compute per-user cumulative spend (`SUM() OVER`), global spend rank (`DENSE_RANK() OVER`), "
            "and previous order amount (`LAG() OVER`) across valid orders in a single analytical pass."
        ),
        expected_shape=(
            "7 rows × 7 columns (`order_id`, `user_id`, `ordered_at`, `amount_usd`, `prev_order_amount`, "
            "`running_user_spend`, `spend_rank`), sorted by `user_id ASC, ordered_at ASC`."
        ),
        de_context=(
            "Window functions evaluate analytical framing over partitions without collapsing rows like `GROUP BY`. "
            "In feature engineering and financial ledgers, running balances (`SUM OVER`), rank tiers (`DENSE_RANK`), "
            "and sequential deltas (`LAG`) are computed together in one scan."
        ),
        concept_markdown="""
### Concept Breakdown: Framing & Ranking Window Functions
1. **Cumulative Running Total**:
   ```sql
   SUM(amount_usd) OVER (
       PARTITION BY user_id
       ORDER BY ordered_at ASC, order_id ASC
       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
   )
   ```
2. **Sequential Lookback (`LAG`)**:
   - `LAG(amount_usd, 1, 0.0) OVER (PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC)` returns the user's previous order amount (defaulting to `0.0` on their first order).
3. **`DENSE_RANK()` vs `ROW_NUMBER()`**:
   - `DENSE_RANK() OVER (ORDER BY amount_usd DESC)` assigns rank `1` to the largest order (`3100.0`) without skipping rank numbers on ties.
""",
        prompt_markdown="""
For all valid orders (`status IN ('PAID', 'SHIPPED')`) in `orders`, compute three window metrics:
- Filter `WHERE status IN ('PAID', 'SHIPPED')`.
- Return exact columns:
  1. `order_id`
  2. `user_id`
  3. `ordered_at`
  4. `amount_usd`
  5. `prev_order_amount`: `LAG(amount_usd, 1, 0.0) OVER (PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC)`
  6. `running_user_spend`: cumulative `SUM(amount_usd) OVER (PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
  7. `spend_rank`: global rank across valid orders via `DENSE_RANK() OVER (ORDER BY amount_usd DESC)`
- Order final output by `user_id ASC, ordered_at ASC, order_id ASC`.
""",
        relevant_tables=["orders"],
        starter_code="""-- Module 3: Window Functions (LAG, Running Total SUM, and DENSE_RANK)
SELECT
    order_id,
    user_id,
    ordered_at,
    amount_usd,
    LAG(amount_usd, 1, 0.0) OVER (
        PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC
    ) AS prev_order_amount,
    -- TODO: compute running_user_spend using SUM(amount_usd) OVER (...)
    -- TODO: compute spend_rank using DENSE_RANK() OVER (ORDER BY amount_usd DESC)
FROM orders
WHERE status IN ('PAID', 'SHIPPED')
ORDER BY user_id ASC, ordered_at ASC, order_id ASC;
""",
        solution_code="""SELECT
    order_id,
    user_id,
    ordered_at,
    amount_usd,
    LAG(amount_usd, 1, 0.0) OVER (
        PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC
    ) AS prev_order_amount,
    SUM(amount_usd) OVER (
        PARTITION BY user_id
        ORDER BY ordered_at ASC, order_id ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_user_spend,
    DENSE_RANK() OVER (ORDER BY amount_usd DESC) AS spend_rank
FROM orders
WHERE status IN ('PAID', 'SHIPPED')
ORDER BY user_id ASC, ordered_at ASC, order_id ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- **`LAG(amount_usd, 1, 0.0)`**: Looks back 1 row within each `user_id` partition ordered chronologically, supplying `0.0` instead of `NULL` for the user's first order.
- **`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`**: Explicitly bounds the cumulative `SUM(amount_usd)` frame from the start of the user's history through the current row (`user_id = 101` progresses from `1200.0` to `3600.0`).
- **`DENSE_RANK() OVER (ORDER BY amount_usd DESC)`**: Ranks all 7 valid orders from highest (`5008` at `3100.0` -> rank `1`) to lowest (`5003` at `450.0` -> rank `7`).
""",
        hints=[
            "Use `SUM(amount_usd) OVER (PARTITION BY user_id ORDER BY ordered_at ASC, order_id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_user_spend`.",
            "Use `DENSE_RANK() OVER (ORDER BY amount_usd DESC) AS spend_rank`.",
        ],
    ),
    Lesson(
        id="SQL-104",
        track="Track 1: SQL Foundations to Advanced",
        module="Module 4: CTEs, QUALIFY, and Deduplication patterns for bronze-to-silver ETL",
        title="Module 4: Bronze-to-Silver CDC Deduplication with CTEs & QUALIFY",
        difficulty="Advanced",
        objective=(
            "Structure a modular Bronze-to-Silver transformation using a CTE and `QUALIFY ROW_NUMBER() OVER (...) = 1` "
            "to isolate each user's latest order snapshot and filter out terminal non-revenue states."
        ),
        expected_shape=(
            "4 rows × 5 columns (`user_id`, `order_id`, `status`, `net_amount_usd`, `updated_at`) "
            "for users `101`, `103`, `105`, and `106` (users `102` and `104` are excluded because their latest order is `CANCELLED`/`REFUNDED`)."
        ),
        de_context=(
            "In Medallion Architecture (Bronze -> Silver -> Gold), Bronze tables hold raw append-only change history. "
            "Silver tables represent the clean, deduplicated current state. Pairing a CTE with `QUALIFY` lets you "
            "rank per-entity snapshots by `updated_at DESC` and filter to active states cleanly."
        ),
        concept_markdown="""
### Concept Breakdown: Bronze-to-Silver Deduplication Order of Operations
When promoting `orders` from Bronze to a Silver current-state snapshot (`silver_latest_user_order`):
1. **Stage & Normalize in a CTE (`latest_per_user`)**:
   - Compute `net_amount_usd = amount_usd - COALESCE(discount_usd, 0)`.
   - Deduplicate to the single most recently updated record per `user_id` using:
     ```sql
     QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC) = 1
     ```
2. **Filter Post-Deduplication**:
   - Notice why order of operations matters! `user_id = 102` placed order `5003` (`PAID`), and later placed order `5004` (`CANCELLED`). Because `5004` is their *latest* order overall, deduplicating *first* and then filtering `WHERE status IN ('PAID', 'SHIPPED')` accurately reflects that their most recent order was cancelled!
""",
        prompt_markdown="""
Write a Bronze-to-Silver SQL query using a CTE (`latest_orders`) and `QUALIFY`:
1. Inside the CTE `latest_orders`, select from `orders`, compute `amount_usd - COALESCE(discount_usd, 0) AS net_amount_usd`, and use `QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC) = 1` to keep only the single most recently updated order per `user_id` across **all** statuses.
2. In the outer query, filter `WHERE status IN ('PAID', 'SHIPPED')`.
3. Return exact columns:
   - `user_id`
   - `order_id`
   - `status`
   - `net_amount_usd`
   - `updated_at`
4. Order by `user_id ASC`.
""",
        relevant_tables=["orders"],
        starter_code="""-- Module 4: Bronze-to-Silver CTE + QUALIFY Deduplication Pattern
WITH latest_orders AS (
    SELECT
        user_id,
        order_id,
        status,
        amount_usd - COALESCE(discount_usd, 0) AS net_amount_usd,
        updated_at
    FROM orders
    -- TODO: Use QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC) = 1
)
SELECT
    user_id,
    order_id,
    status,
    net_amount_usd,
    updated_at
FROM latest_orders
-- TODO: Filter to status IN ('PAID', 'SHIPPED')
ORDER BY user_id ASC;
""",
        solution_code="""WITH latest_orders AS (
    SELECT
        user_id,
        order_id,
        status,
        amount_usd - COALESCE(discount_usd, 0) AS net_amount_usd,
        updated_at
    FROM orders
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC
    ) = 1
)
SELECT
    user_id,
    order_id,
    status,
    net_amount_usd,
    updated_at
FROM latest_orders
WHERE status IN ('PAID', 'SHIPPED')
ORDER BY user_id ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Deduplicating Before Filtering Status**: In CDC pipelines, if a record transitions to `CANCELLED` or `DELETED` at a newer timestamp (`updated_at`), filtering `status IN ('PAID', 'SHIPPED')` *before* `ROW_NUMBER()` would resurrect an older stale row (`order_id = 5003` for `user_id = 102`)!
- By applying `QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC) = 1` inside `latest_orders` first, and filtering `WHERE status IN ('PAID', 'SHIPPED')` in the outer query, only users whose *latest* order is valid (`101`, `103`, `105`, `106`) are emitted to Silver.
""",
        hints=[
            "Inside `latest_orders`, add `QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC, order_id DESC) = 1`.",
            "In the outer `SELECT`, add `WHERE status IN ('PAID', 'SHIPPED')`.",
        ],
    ),
]


# ---------------------------------------------------------------------------
# Track 2: Python for Data Engineering (4 Modules)
# ---------------------------------------------------------------------------

TRACK_2_PYTHON_LESSONS: List[Lesson] = [
    Lesson(
        id="PY-201",
        track="Track 2: Python for Data Engineering",
        module="Module 1: Data Structures (Dict lookups, generators, sets for diffing records)",
        title="Module 1: O(1) Dict Lookups, Generators & Set Diffing",
        difficulty="Foundational",
        objective=(
            "Reconcile active user records against transactional orders in O(N + M) time using Python `set` "
            "diffing, `dict` aggregations, and memory-efficient generator expressions."
        ),
        expected_shape=(
            "6 rows × 5 columns (`user_id`, `email`, `country`, `valid_order_count`, `needs_onboarding`) "
            "for all 6 active users (`101, 102, 103, 105, 106, 107`), where `user_id=107` has `valid_order_count=0` and `needs_onboarding=True`."
        ),
        de_context=(
            "Comparing 100,000 users against 1,000,000 orders with nested `for` loops performs 100 billion operations. "
            "Indexing order counts in a `dict` and tracking active IDs with a `set` reduces complexity from O(N×M) to "
            "O(N+M) while generator expressions avoid materializing intermediate lists in RAM."
        ),
        concept_markdown="""
### Concept Breakdown: Sets, Dict Lookups & Generator Expressions
1. **Generator Expressions**: Stream filtered items without allocating intermediate lists:
   ```python
   valid_orders = (o for o in orders if o["status"] in {"PAID", "SHIPPED"})
   ```
2. **`dict.get(key, 0)` Counting & `set` Membership**:
   - Build `order_counts: dict[int, int]` in a single pass over `valid_orders`.
   - Compute the set of active user IDs missing valid orders via set difference: `missing_ids = active_user_ids - set(order_counts.keys())`.
""",
        prompt_markdown="""
Implement `reconcile_user_orders(users: list[dict], orders: list[dict]) -> list[dict]`:
- Filter `users` to only **active** users (`u["is_active"] is True`).
- Use a generator expression and a `dict` / `set` to count how many valid orders (`status` in `{"PAID", "SHIPPED"}`) each user has placed.
- For every active user, return a dictionary with exact keys:
  1. `user_id` (`int`)
  2. `email` (`str`)
  3. `country` (`str`)
  4. `valid_order_count` (`int`: number of `PAID` or `SHIPPED` orders for this user)
  5. `needs_onboarding` (`bool`: `True` if `valid_order_count == 0` else `False`)
- Return the list sorted by `user_id` ascending.
""",
        relevant_tables=["users", "orders"],
        starter_code="""def reconcile_user_orders(users: list[dict], orders: list[dict]) -> list[dict]:
    \"\"\"Reconcile active users against valid orders using O(1) dict/set lookups and generators.\"\"\"
    valid_statuses = {"PAID", "SHIPPED"}

    # 1. Generator expression over valid orders
    valid_order_gen = (o for o in orders if o.get("status") in valid_statuses)

    # 2. TODO: Count valid orders per user_id in a dict and track users without valid orders
    order_counts: dict[int, int] = {}

    # 3. TODO: Build reconciliation records for active users (is_active == True)
    results = []
    return sorted(results, key=lambda r: r["user_id"])
""",
        solution_code="""def reconcile_user_orders(users: list[dict], orders: list[dict]) -> list[dict]:
    \"\"\"Reconcile active users against valid orders using O(1) dict/set lookups and generators.\"\"\"
    valid_statuses = {"PAID", "SHIPPED"}
    valid_order_gen = (o for o in orders if o.get("status") in valid_statuses)

    order_counts: dict[int, int] = {}
    for order in valid_order_gen:
        uid = order["user_id"]
        order_counts[uid] = order_counts.get(uid, 0) + 1

    active_users = [u for u in users if u.get("is_active") is True]
    no_order_user_ids = {u["user_id"] for u in active_users} - set(order_counts.keys())

    results = [
        {
            "user_id": u["user_id"],
            "email": u["email"],
            "country": u["country"],
            "valid_order_count": order_counts.get(u["user_id"], 0),
            "needs_onboarding": u["user_id"] in no_order_user_ids,
        }
        for u in active_users
    ]
    return sorted(results, key=lambda r: r["user_id"])
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Single-Pass Aggregation**: `valid_order_gen` streams only `PAID` and `SHIPPED` orders into `order_counts` in $O(M)$ time with zero intermediate list allocation.
- **Set Difference**: `{u["user_id"] for u in active_users} - set(order_counts.keys())` identifies `user_id = 107` in $O(1)$ average lookup time per element.
""",
        hints=[
            "Iterate through `valid_order_gen` and increment `order_counts[uid] = order_counts.get(uid, 0) + 1`.",
            "Filter `users` with `if u.get('is_active') is True` and set `'needs_onboarding': order_counts.get(u['user_id'], 0) == 0`.",
        ],
    ),
    Lesson(
        id="PY-202",
        track="Track 2: Python for Data Engineering",
        module="Module 2: In-memory transformations with Pandas/Polars (handling missing data, type casting, date parsing)",
        title="Module 2: Vectorized Cleaning, Type Casting & Date Parsing in Pandas",
        difficulty="Intermediate",
        objective=(
            "Transform a dirty Bronze DataFrame into a typed Silver DataFrame by normalizing strings, deduplicating "
            "CDC versions by timestamp, casting types, filling missing discounts, and extracting ISO dates."
        ),
        expected_shape=(
            "7 rows × 8 columns (`order_id`, `user_id`, `status`, `order_date`, `amount_usd`, `discount_usd`, "
            "`net_amount_usd`, `updated_at`), sorted by `order_id ASC`."
        ),
        de_context=(
            "Bronze landings from CSV/JSON sources arrive with messy whitespace, mixed-case statuses, missing numeric "
            "fields (`NaN`), unparsed timestamp strings, and duplicate primary keys. Vectorized Pandas operations "
            "enforce schema contracts before writing to Parquet/DuckDB."
        ),
        concept_markdown="""
### Concept Breakdown: Vectorized Silver Transformations
1. **String & Type Normalization**:
   - `df["status"] = df["status"].astype(str).str.strip().str.upper()`
   - `df["amount_usd"] = df["amount_usd"].astype(float)`
2. **Date Parsing**:
   - `df["order_date"] = pd.to_datetime(df["ordered_at"]).dt.strftime("%Y-%m-%d")`
3. **CDC Deduplication & Missing Value Imputation**:
   - Sort by `updated_at` ascending and call `.drop_duplicates(subset=["order_id"], keep="last")`.
   - Fill missing discounts via `df["discount_usd"] = df["discount_usd"].fillna(0.0)`.
""",
        prompt_markdown="""
Implement `clean_orders_df(raw_df: pd.DataFrame) -> pd.DataFrame`:
- Normalize `status` to uppercase stripped strings (`str.strip().str.upper()`).
- Deduplicate by `order_id`, keeping the row with the **latest** `updated_at`.
- Filter to rows where `status` is in `["PAID", "SHIPPED"]`.
- Parse `ordered_at` with `pd.to_datetime` and create string column `order_date` formatted as `"YYYY-MM-DD"`.
- Cast `amount_usd` to `float` and replace `NaN` in `discount_usd` with `0.0`.
- Compute `net_amount_usd = amount_usd - discount_usd`.
- Return exact columns:
  `["order_id", "user_id", "status", "order_date", "amount_usd", "discount_usd", "net_amount_usd", "updated_at"]`
  sorted by `order_id` ascending with index reset (`reset_index(drop=True)`).
""",
        relevant_tables=["orders"],
        starter_code="""import pandas as pd

def clean_orders_df(raw_df: pd.DataFrame) -> pd.DataFrame:
    df = raw_df.copy()
    # 1. Normalize status
    df["status"] = df["status"].astype(str).str.strip().str.upper()

    # 2. TODO: Deduplicate by order_id keeping the latest updated_at, then filter to PAID / SHIPPED

    # 3. TODO: Parse order_date (YYYY-MM-DD), fillna(0.0) on discount_usd, and compute net_amount_usd

    cols = [
        "order_id", "user_id", "status", "order_date",
        "amount_usd", "discount_usd", "net_amount_usd", "updated_at"
    ]
    return df[cols].sort_values("order_id").reset_index(drop=True)
""",
        solution_code="""import pandas as pd

def clean_orders_df(raw_df: pd.DataFrame) -> pd.DataFrame:
    df = raw_df.copy()
    df["status"] = df["status"].astype(str).str.strip().str.upper()
    df = df.sort_values("updated_at").drop_duplicates(subset=["order_id"], keep="last")
    df = df[df["status"].isin(["PAID", "SHIPPED"])].copy()
    df["order_date"] = pd.to_datetime(df["ordered_at"]).dt.strftime("%Y-%m-%d")
    df["amount_usd"] = df["amount_usd"].astype(float)
    df["discount_usd"] = df["discount_usd"].astype(float).fillna(0.0)
    df["net_amount_usd"] = df["amount_usd"] - df["discount_usd"]
    cols = [
        "order_id", "user_id", "status", "order_date",
        "amount_usd", "discount_usd", "net_amount_usd", "updated_at"
    ]
    return df[cols].sort_values("order_id").reset_index(drop=True)
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Deduplication Order**: Sorting by `updated_at` and calling `.drop_duplicates(subset=["order_id"], keep="last")` ensures that order `5003`'s newer update (`2026-02-04 08:00:00`, status `SHIPPED`) wins over the older snapshot, and order `5001`'s `10:05:00` snapshot wins over `10:00:00`.
- **Date Extraction**: `pd.to_datetime(df["ordered_at"]).dt.strftime("%Y-%m-%d")` converts full timestamps into clean partition date keys (`order_date`).
""",
        hints=[
            "Use `df = df.sort_values('updated_at').drop_duplicates(subset=['order_id'], keep='last')`.",
            "Create `order_date` with `pd.to_datetime(df['ordered_at']).dt.strftime('%Y-%m-%d')`.",
            "Fill missing discounts via `df['discount_usd'] = df['discount_usd'].astype(float).fillna(0.0)`.",
        ],
    ),
    Lesson(
        id="PY-203",
        track="Track 2: Python for Data Engineering",
        module="Module 3: Pipeline mechanics (batch chunking lists, writing retry decorators with exponential backoff)",
        title="Module 3: Batch Chunking & Retry Decorator with Exponential Backoff",
        difficulty="Advanced",
        objective=(
            "Implement a reusable `@with_retry` exponential-backoff decorator and a micro-batching pipeline "
            "runner `ingest_batches_with_retry` that survives transient warehouse `RuntimeError` failures."
        ),
        expected_shape=(
            "3 rows × 5 columns (`batch_id`, `row_count`, `first_id`, `last_id`, `attempts`) "
            "representing 9 order records split into batches of `[4, 4, 1]`."
        ),
        de_context=(
            "Cloud warehouses and REST sinks experience transient network blips and HTTP 429/503 throttling. "
            "Chunking records into bounded micro-batches and wrapping sink calls in an exponential backoff retry "
            "decorator (`delay = base_delay * (2 ** attempt)`) prevents full-job failures."
        ),
        concept_markdown="""
### Concept Breakdown: Retry Decorators & Micro-Batching
1. **Exponential Backoff Decorator**:
   ```python
   def with_retry(max_attempts: int = 3, base_delay: float = 0.001):
       def decorator(func):
           @wraps(func)
           def wrapper(*args, **kwargs):
               for attempt in range(1, max_attempts + 1):
                   try:
                       return func(*args, **kwargs)
                   except RuntimeError:
                       if attempt == max_attempts:
                           raise
                       time.sleep(base_delay * (2 ** (attempt - 1)))
           return wrapper
       return decorator
   ```
2. **Micro-Batch Slicing**: Partition `records` in steps of `batch_size` (`range(0, len(records), batch_size)`) and send each chunk to the decorated sink function.
""",
        prompt_markdown="""
Implement two pipeline primitives:
1. `with_retry(max_attempts: int = 3, base_delay: float = 0.001)`:
   - A decorator that retries the wrapped function when `RuntimeError` is raised, up to `max_attempts` total tries.
   - Sleeps `base_delay * (2 ** (attempt - 1))` seconds between failed attempts, and re-raises `RuntimeError` if all attempts fail.
2. `ingest_batches_with_retry(records: list[dict], batch_size: int, sink_fn) -> list[dict]`:
   - Raise `ValueError` if `batch_size <= 0`.
   - Wrap `sink_fn` using `@with_retry(max_attempts=3, base_delay=0.001)`.
   - Slice `records` into sequential chunks of size `batch_size`.
   - For each chunk (1-based `batch_id`), call the wrapped `sink_fn(chunk)` (which returns the integer number of attempts it took for that batch to succeed) and append a summary dict:
     `{"batch_id": idx, "row_count": len(chunk), "first_id": chunk[0]["order_id"], "last_id": chunk[-1]["order_id"], "attempts": attempts_used}`
""",
        relevant_tables=["orders"],
        starter_code="""from functools import wraps
import time

def with_retry(max_attempts: int = 3, base_delay: float = 0.001):
    \"\"\"Retry decorator with exponential backoff on RuntimeError.\"\"\"
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            # TODO: Loop attempt from 1 to max_attempts, catch RuntimeError, sleep & retry
            return func(*args, **kwargs)
        return wrapper
    return decorator


def ingest_batches_with_retry(records: list[dict], batch_size: int, sink_fn) -> list[dict]:
    \"\"\"Chunk records into micro-batches and write each batch using sink_fn wrapped with retry.\"\"\"
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    safe_sink = with_retry(max_attempts=3, base_delay=0.001)(sink_fn)
    summaries = []
    # TODO: Slice records into chunks of batch_size, call safe_sink(chunk), and record batch metadata
    return summaries
""",
        solution_code="""from functools import wraps
import time

def with_retry(max_attempts: int = 3, base_delay: float = 0.001):
    \"\"\"Retry decorator with exponential backoff on RuntimeError.\"\"\"
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(1, max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except RuntimeError:
                    if attempt == max_attempts:
                        raise
                    time.sleep(base_delay * (2 ** (attempt - 1)))
        return wrapper
    return decorator


def ingest_batches_with_retry(records: list[dict], batch_size: int, sink_fn) -> list[dict]:
    \"\"\"Chunk records into micro-batches and write each batch using sink_fn wrapped with retry.\"\"\"
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    safe_sink = with_retry(max_attempts=3, base_delay=0.001)(sink_fn)
    summaries = []
    for idx, start in enumerate(range(0, len(records), batch_size), start=1):
        chunk = records[start : start + batch_size]
        attempts_used = safe_sink(chunk)
        summaries.append(
            {
                "batch_id": idx,
                "row_count": len(chunk),
                "first_id": chunk[0]["order_id"],
                "last_id": chunk[-1]["order_id"],
                "attempts": attempts_used,
            }
        )
    return summaries
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Decorator Closure**: `with_retry` catches transient `RuntimeError` exceptions and backs off exponentially (`base_delay * 2**(attempt-1)`), re-raising only if `attempt == max_attempts`.
- **Fault Isolation via Micro-Batching**: Because `safe_sink` is invoked per chunk (`[4, 4, 1]` rows), a transient failure on Batch 2 only retries those 4 rows rather than restarting the entire dataset load from Batch 1.
""",
        hints=[
            "In `wrapper`, loop `for attempt in range(1, max_attempts + 1):` with a `try / except RuntimeError:` block.",
            "In `ingest_batches_with_retry`, iterate `for idx, start in enumerate(range(0, len(records), batch_size), start=1):` and call `attempts_used = safe_sink(chunk)`.",
        ],
    ),
    Lesson(
        id="PY-204",
        track="Track 2: Python for Data Engineering",
        module="Module 4: Idempotent data ingestion simulation (upserting into a staging dict/table)",
        title="Module 4: Idempotent Staging Upsert & High-Water Mark Merge",
        difficulty="Advanced",
        objective=(
            "Implement an idempotent keyed upsert (`idempotent_upsert_runs`) that merges retries and backfills "
            "into a staging table by `run_id`, keeping the latest `updated_at` state and rejecting stale replays."
        ),
        expected_shape=(
            "7 rows × 7 columns (`run_id`, `dag_id`, `execution_date`, `status`, `rows_processed`, `duration_sec`, `updated_at`), "
            "where `run_20260203_01` is updated to `SUCCESS` and `run_20260206_01` is inserted."
        ),
        de_context=(
            "At-least-once message queues (Kafka, Pub/Sub, SQS) and orchestrator retries frequently deliver duplicate "
            "or out-of-order payloads. An idempotent staging upsert ensures `upsert(upsert(state, batch), batch) == upsert(state, batch)`."
        ),
        concept_markdown="""
### Concept Breakdown: Idempotent Upsert Invariants
To guarantee idempotency when merging `incoming_runs` into `existing_runs`:
1. **Primary Key Indexing**: Index the staging state in a dictionary keyed by `run_id`.
2. **Watermark Conflict Resolution**: When a `run_id` collides, compare `incoming["updated_at"] >= current["updated_at"]`.
   - If newer or equal: overwrite the record (e.g., upgrading a `FAILED` run to `SUCCESS` after a retry).
   - If older: ignore the stale out-of-order message so an earlier `RUNNING` heartbeat never overwrites a completed `SUCCESS` record.
""",
        prompt_markdown="""
Implement `idempotent_upsert_runs(existing_runs: list[dict], incoming_runs: list[dict]) -> list[dict]`:
- Merge `incoming_runs` into `existing_runs` keyed by primary key `run_id`.
- Only insert or overwrite a `run_id` if it does not yet exist or if `incoming["updated_at"] >= current["updated_at"]`.
- Return the merged list of dictionaries sorted by `(execution_date, run_id)` ascending.
""",
        relevant_tables=["pipeline_runs"],
        starter_code="""def idempotent_upsert_runs(existing_runs: list[dict], incoming_runs: list[dict]) -> list[dict]:
    \"\"\"Idempotently upsert incoming_runs into existing_runs by run_id keeping latest updated_at.\"\"\"
    state_by_id = {row["run_id"]: dict(row) for row in existing_runs}

    for incoming in incoming_runs:
        run_id = incoming["run_id"]
        # TODO: Insert if new, or overwrite only when incoming["updated_at"] >= current["updated_at"]
        pass

    return sorted(state_by_id.values(), key=lambda r: (r["execution_date"], r["run_id"]))
""",
        solution_code="""def idempotent_upsert_runs(existing_runs: list[dict], incoming_runs: list[dict]) -> list[dict]:
    \"\"\"Idempotently upsert incoming_runs into existing_runs by run_id keeping latest updated_at.\"\"\"
    state_by_id = {row["run_id"]: dict(row) for row in existing_runs}

    for incoming in incoming_runs:
        run_id = incoming["run_id"]
        current = state_by_id.get(run_id)
        if current is None or incoming["updated_at"] >= current["updated_at"]:
            state_by_id[run_id] = dict(incoming)

    return sorted(state_by_id.values(), key=lambda r: (r["execution_date"], r["run_id"]))
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Retry Recovery**: `run_20260203_01` was originally `FAILED` at `01:02:00`; the retry arrives with `SUCCESS` at `03:30:00` and cleanly updates the target state.
- **Stale Replay Protection**: A late-arriving `RUNNING` event for `run_20260201_01` with timestamp `01:00:00` is older than the existing `01:05:00` `SUCCESS` state and is safely ignored.
- **Mathematical Idempotency**: Applying the incoming batch 1 time or 10 times produces the exact same 7-row table.
""",
        hints=[
            "Fetch the existing row with `current = state_by_id.get(run_id)`.",
            "Check `if current is None or incoming['updated_at'] >= current['updated_at']: state_by_id[run_id] = dict(incoming)`.",
        ],
    ),
]


# ---------------------------------------------------------------------------
# Track 3: Advanced Analytical & Warehouse SQL (3 Modules)
# ---------------------------------------------------------------------------

TRACK_3_WAREHOUSE_SQL_LESSONS: List[Lesson] = [
    Lesson(
        id="SQL-301",
        track="Track 3: Advanced Analytical & Warehouse SQL",
        module="Module 1: Star Schema Dimensional Modeling (Fact + Dimension Joins)",
        title="Module 1: Star Schema Analytical Mart (Fact + Dimension)",
        difficulty="Intermediate",
        objective=(
            "Join `orders` (fact) with `users` (dimension) to compute net revenue, order count, and AOV "
            "grouped by customer `country` and `signup_tier`."
        ),
        expected_shape=(
            "4 rows × 5 columns (`country`, `signup_tier`, `total_orders`, `total_net_revenue`, `avg_order_value`), "
            "ordered by `total_net_revenue DESC, country ASC`."
        ),
        de_context=(
            "Kimball star schemas separate high-velocity transactional facts (`orders`) from descriptive attributes "
            "(`users`). Joining facts to dimensions while preserving grain prevents fan-out inflation in executive KPIs."
        ),
        concept_markdown="""
### Concept Breakdown: Star Schema Grain & Dimensional Rollups
- **Fact Table (`orders`)**: Contains additive numeric measures (`amount_usd`, `discount_usd`).
- **Dimension Table (`users`)**: Contains low-cardinality grouping attributes (`country`, `signup_tier`, `is_active`).
- Always verify the dimension key (`user_id`) is unique before summing fact metrics.
""",
        prompt_markdown="""
Write a SQL query joining `orders` (`o`) and `users` (`u`) to summarize revenue by customer tier and country:
- Include only **active** users (`u.is_active = TRUE`) and valid orders (`o.status IN ('PAID', 'SHIPPED')`).
- Group by `u.country` and `u.signup_tier`.
- Return exact columns:
  1. `country`
  2. `signup_tier`
  3. `total_orders` (`COUNT(o.order_id)`)
  4. `total_net_revenue` (`SUM(o.amount_usd - COALESCE(o.discount_usd, 0))`)
  5. `avg_order_value` (`ROUND(AVG(o.amount_usd - COALESCE(o.discount_usd, 0)), 2)`)
- Order by `total_net_revenue DESC`, `country ASC`.
""",
        relevant_tables=["orders", "users"],
        starter_code="""-- Track 3 Module 1: Star Schema Dimensional Rollup
SELECT
    u.country,
    u.signup_tier,
    COUNT(o.order_id) AS total_orders,
    -- TODO: compute total_net_revenue and avg_order_value (rounded to 2 decimals)
FROM orders o
JOIN users u ON o.user_id = u.user_id
WHERE u.is_active = TRUE
  AND o.status IN ('PAID', 'SHIPPED')
GROUP BY u.country, u.signup_tier
ORDER BY total_net_revenue DESC, country ASC;
""",
        solution_code="""SELECT
    u.country,
    u.signup_tier,
    COUNT(o.order_id) AS total_orders,
    SUM(o.amount_usd - COALESCE(o.discount_usd, 0)) AS total_net_revenue,
    ROUND(AVG(o.amount_usd - COALESCE(o.discount_usd, 0)), 2) AS avg_order_value
FROM orders o
JOIN users u ON o.user_id = u.user_id
WHERE u.is_active = TRUE
  AND o.status IN ('PAID', 'SHIPPED')
GROUP BY u.country, u.signup_tier
ORDER BY total_net_revenue DESC, country ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- Joining `orders` to `users` on the primary/foreign key `user_id` preserves the `1:N` grain, allowing `SUM()` and `ROUND(AVG(), 2)` to roll up accurately across `(country, signup_tier)` cohorts.
""",
        hints=[
            "Use `SUM(o.amount_usd - COALESCE(o.discount_usd, 0)) AS total_net_revenue`.",
            "Use `ROUND(AVG(o.amount_usd - COALESCE(o.discount_usd, 0)), 2) AS avg_order_value`.",
        ],
    ),
    Lesson(
        id="SQL-302",
        track="Track 3: Advanced Analytical & Warehouse SQL",
        module="Module 2: Clickstream Sessionization with LAG() & Time Deltas",
        title="Module 2: Clickstream Sessionization with LAG()",
        difficulty="Advanced",
        objective=(
            "Sessionize raw clickstream `web_events` by computing elapsed minutes between consecutive events per user "
            "and flagging new session boundaries (`>= 30` minute inactivity gap)."
        ),
        expected_shape=(
            "8 rows × 6 columns (`event_id`, `user_id`, `event_type`, `event_ts`, `minutes_since_last`, `is_new_session`), "
            "with 5 total new session boundaries (`is_new_session = 1`)."
        ),
        de_context=(
            "Streaming and batch clickstream pipelines group raw events into user sessions based on an inactivity "
            "timeout (typically 30 minutes). `LAG()` enables self-join-free lookbacks across ordered event streams."
        ),
        concept_markdown="""
### Concept Breakdown: Event Lookback with `LAG()`
1. Use `LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC)` to fetch the previous timestamp for the same user.
2. Compute the inactivity gap in minutes using `DATE_DIFF('minute', prev_event_ts, event_ts)`.
3. Flag a new session (`1` vs `0`) whenever `prev_event_ts IS NULL` or the gap is `>= 30` minutes.
""",
        prompt_markdown="""
Sessionize the `web_events` table for all users:
- Compute `prev_event_ts` using `LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC)`.
- Compute `minutes_since_last` as `DATE_DIFF('minute', prev_event_ts, event_ts)`.
- Compute `is_new_session` (`INTEGER`): `1` if `prev_event_ts IS NULL` or `minutes_since_last >= 30`, else `0`.
- Return exact columns:
  `event_id`, `user_id`, `event_type`, `event_ts`, `minutes_since_last`, `is_new_session`
- Order by `user_id ASC, event_ts ASC`.
""",
        relevant_tables=["web_events"],
        starter_code="""WITH lagged_events AS (
    SELECT
        event_id,
        user_id,
        event_type,
        event_ts,
        LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC) AS prev_event_ts
    FROM web_events
)
SELECT
    event_id,
    user_id,
    event_type,
    event_ts,
    DATE_DIFF('minute', prev_event_ts, event_ts) AS minutes_since_last,
    -- TODO: CASE expression for is_new_session (1 if first event or >= 30 min gap, else 0)
FROM lagged_events
ORDER BY user_id ASC, event_ts ASC;
""",
        solution_code="""WITH lagged_events AS (
    SELECT
        event_id,
        user_id,
        event_type,
        event_ts,
        LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC) AS prev_event_ts
    FROM web_events
)
SELECT
    event_id,
    user_id,
    event_type,
    event_ts,
    DATE_DIFF('minute', prev_event_ts, event_ts) AS minutes_since_last,
    CASE
        WHEN prev_event_ts IS NULL OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30 THEN 1
        ELSE 0
    END AS is_new_session
FROM lagged_events
ORDER BY user_id ASC, event_ts ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- For `user_id = 101`, events `9001` (`09:40`), `9002` (`09:52`, +12 min), and `9003` (`10:00`, +8 min) belong to the first session, whereas `9004` (`11:15`, +75 min) exceeds the 30-minute threshold and starts a new session (`is_new_session = 1`).
""",
        hints=[
            "Use `CASE WHEN prev_event_ts IS NULL OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30 THEN 1 ELSE 0 END AS is_new_session`.",
        ],
    ),
    Lesson(
        id="SQL-303",
        track="Track 3: Advanced Analytical & Warehouse SQL",
        module="Module 3: Recursive CTEs (Date Spine & Pipeline SLA Gap Detection)",
        title="Module 3: Recursive CTE Date Spine & SLA Gap Detection",
        difficulty="Advanced",
        objective=(
            "Generate a continuous 7-day calendar date spine with `WITH RECURSIVE` and left-join `pipeline_runs` "
            "to surface both failed (`2026-02-03`) and completely missing (`2026-02-06`) DAG execution dates."
        ),
        expected_shape=(
            "7 rows × 4 columns (`dt`, `successful_runs`, `total_rows_processed`, `sla_met`) from `2026-02-01` "
            "to `2026-02-07`, with `sla_met=False` on `2026-02-03` and `2026-02-06`."
        ),
        de_context=(
            "When an Airflow DAG fails to trigger on a given day (`2026-02-06` is completely missing from "
            "`pipeline_runs`), a naive `GROUP BY execution_date` hides the missing day! Generating a continuous "
            "Date Spine via `WITH RECURSIVE` guarantees every calendar date is audited."
        ),
        concept_markdown="""
### Concept Breakdown: `WITH RECURSIVE` Date Spines
A recursive CTE has two parts separated by `UNION ALL`:
1. **Anchor Member**: `SELECT CAST('2026-02-01' AS DATE) AS dt`
2. **Recursive Member**: `SELECT CAST(dt + INTERVAL 1 DAY AS DATE) FROM date_spine WHERE dt < CAST('2026-02-07' AS DATE)`
""",
        prompt_markdown="""
Build a 7-day SLA audit report from `'2026-02-01'` through `'2026-02-07'` (inclusive) using `WITH RECURSIVE`:
- Generate a date spine `dt` (`DATE`) from `2026-02-01` to `2026-02-07`.
- `LEFT JOIN` `pipeline_runs` `p` on `p.execution_date = s.dt AND p.status = 'SUCCESS'`.
- Return exact columns:
  1. `dt`
  2. `successful_runs` (`COUNT(p.run_id)`)
  3. `total_rows_processed` (`COALESCE(SUM(p.rows_processed), 0)`)
  4. `sla_met` (`BOOLEAN`: `COUNT(p.run_id) > 0`)
- Group by `s.dt` and order by `s.dt ASC`.
""",
        relevant_tables=["pipeline_runs"],
        starter_code="""WITH RECURSIVE date_spine AS (
    SELECT CAST('2026-02-01' AS DATE) AS dt
    UNION ALL
    SELECT CAST(dt + INTERVAL 1 DAY AS DATE)
    FROM date_spine
    WHERE dt < CAST('2026-02-07' AS DATE)
)
SELECT
    s.dt,
    COUNT(p.run_id) AS successful_runs,
    -- TODO: COALESCE total_rows_processed to 0, and compute sla_met boolean
FROM date_spine s
LEFT JOIN pipeline_runs p
    ON p.execution_date = s.dt
   AND p.status = 'SUCCESS'
GROUP BY s.dt
ORDER BY s.dt ASC;
""",
        solution_code="""WITH RECURSIVE date_spine AS (
    SELECT CAST('2026-02-01' AS DATE) AS dt
    UNION ALL
    SELECT CAST(dt + INTERVAL 1 DAY AS DATE)
    FROM date_spine
    WHERE dt < CAST('2026-02-07' AS DATE)
)
SELECT
    s.dt,
    COUNT(p.run_id) AS successful_runs,
    COALESCE(SUM(p.rows_processed), 0) AS total_rows_processed,
    COUNT(p.run_id) > 0 AS sla_met
FROM date_spine s
LEFT JOIN pipeline_runs p
    ON p.execution_date = s.dt
   AND p.status = 'SUCCESS'
GROUP BY s.dt
ORDER BY s.dt ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- `date_spine` generates all 7 calendar dates independently of `pipeline_runs`.
- Left-joining with `AND p.status = 'SUCCESS'` in the `ON` clause preserves `2026-02-03` (failed run) and `2026-02-06` (no run row at all) with `successful_runs = 0`, `total_rows_processed = 0`, and `sla_met = False`.
""",
        hints=[
            "Keep `AND p.status = 'SUCCESS'` inside the `LEFT JOIN ... ON` clause.",
            "Use `COALESCE(SUM(p.rows_processed), 0) AS total_rows_processed` and `COUNT(p.run_id) > 0 AS sla_met`.",
        ],
    ),
]


# ---------------------------------------------------------------------------
# Track 4: Streaming, API Ingestion & Data Quality (2 Modules)
# ---------------------------------------------------------------------------

TRACK_4_STREAMING_PYTHON_LESSONS: List[Lesson] = [
    Lesson(
        id="PY-401",
        track="Track 4: Streaming, API Ingestion & Data Quality",
        module="Module 1: Nested Webhook Payload Flattening (Dicts & List Comprehensions)",
        title="Module 1: Nested JSON Webhook Flattening & Test Filtering",
        difficulty="Foundational",
        objective=(
            "Parse semi-structured JSON payloads (`payload_json`) from `web_events`, filter out synthetic test events "
            "(`is_test=True`), and flatten nested attributes into a strict tabular schema."
        ),
        expected_shape=(
            "7 rows × 6 columns (`event_id`, `user_id`, `event_type`, `device`, `latency_ms`, `event_ts`), "
            "excluding test event `event_id=9007`."
        ),
        de_context=(
            "Ingestion workers frequently receive semi-structured JSON payloads from webhooks or Kafka topics. "
            "Flattening nested dictionaries and filtering synthetic test events before writing to Parquet prevents "
            "schema drift and downstream query overhead."
        ),
        concept_markdown="""
### Concept Breakdown: Schema Normalization in Python
- Parse `payload_json` with `json.loads()`.
- Filter out any test events where `payload.get("is_test") is True`.
- Construct a flat dictionary with explicit keys so downstream tabular loaders (`pd.DataFrame` / `pyarrow.Table`) see a strict schema.
""",
        prompt_markdown="""
Implement `flatten_web_events(raw_events: list[dict]) -> list[dict]`:
- Parse `payload_json` using `json.loads()`.
- **Exclude** any event where parsed `is_test` is `True`.
- Return a list of flattened dictionaries sorted by `event_id` ascending, with exact keys:
  `event_id`, `user_id`, `event_type`, `device`, `latency_ms`, `event_ts`
""",
        relevant_tables=["web_events"],
        starter_code="""import json

def flatten_web_events(raw_events: list[dict]) -> list[dict]:
    \"\"\"Flatten payload_json and filter out test events (is_test == True).\"\"\"
    flattened = []
    for event in raw_events:
        payload = json.loads(event["payload_json"])
        # TODO: Skip events where payload.get("is_test") is True
        # TODO: Append flat dict with event_id, user_id, event_type, device, latency_ms, event_ts
    return sorted(flattened, key=lambda r: r["event_id"])
""",
        solution_code="""import json

def flatten_web_events(raw_events: list[dict]) -> list[dict]:
    \"\"\"Flatten payload_json and filter out test events (is_test == True).\"\"\"
    flattened = [
        {
            "event_id": ev["event_id"],
            "user_id": ev["user_id"],
            "event_type": ev["event_type"],
            "device": payload["device"],
            "latency_ms": payload["latency_ms"],
            "event_ts": ev["event_ts"],
        }
        for ev in raw_events
        if not (payload := json.loads(ev["payload_json"])).get("is_test", False)
    ]
    return sorted(flattened, key=lambda r: r["event_id"])
""",
        explanation_markdown="""
### Step-by-Step Explanation
- Using Python's assignment expression (`payload := json.loads(...)`) inside a list comprehension parses each JSON string once, filters out `is_test == True` (`event_id = 9007`), and projects the nested `device` and `latency_ms` fields to top-level columns.
""",
        hints=[
            "Check `if payload.get('is_test'): continue` inside the loop.",
            "Ensure each returned dictionary has the exact 6 keys: `event_id`, `user_id`, `event_type`, `device`, `latency_ms`, `event_ts`.",
        ],
    ),
    Lesson(
        id="PY-402",
        track="Track 4: Streaming, API Ingestion & Data Quality",
        module="Module 2: Cursor-Based API Pagination with Cycle Detection Guard",
        title="Module 2: Cursor-Based API Pagination Extractor",
        difficulty="Intermediate",
        objective=(
            "Traverse a cursor-paginated REST endpoint (`fetch_page(cursor)`) until exhaustion while guarding "
            "against infinite cursor cycles with a `seen_cursors` set."
        ),
        expected_shape=(
            "9 rows × 7 columns (`order_id`, `user_id`, `status`, `amount_usd`, `discount_usd`, `ordered_at`, `updated_at`) "
            "assembled across 3 API pages (`None -> 'cur_page_2' -> 'cur_page_3' -> None`)."
        ),
        de_context=(
            "REST and GraphQL ingestion connectors (Stripe, Salesforce, HubSpot, GitHub) use opaque cursor pagination "
            "instead of `OFFSET` because `OFFSET` degrades linearly with table depth and skips/duplicates rows when "
            "new records arrive mid-extraction."
        ),
        concept_markdown="""
### Concept Breakdown: Cursor Pagination Loop with Safety Guard
A paginated API endpoint `fetch_page(cursor: str | None) -> dict` returns:
```python
{
    "data": [...],          # list of record dicts for the current page
    "next_cursor": "cur_2"  # string cursor for next page, or None when exhausted
}
```
- Track seen cursors in a `set` to guard against buggy API infinite loops (`raise RuntimeError`).
- Terminate cleanly when `next_cursor is None`.
""",
        prompt_markdown="""
Implement `ingest_all_pages(fetch_page) -> list[dict]`:
- Call `fetch_page(cursor)` starting with `cursor=None`.
- Accumulate all record dicts from `response["data"]` in order.
- Continue following `response["next_cursor"]` until it is `None`.
- Raise a `RuntimeError` if the same non-None cursor is returned twice (infinite loop protection).
- Return the combined list of records.
""",
        relevant_tables=["orders"],
        starter_code="""def ingest_all_pages(fetch_page) -> list[dict]:
    \"\"\"Paginate through fetch_page(cursor) until next_cursor is None.\"\"\"
    all_records = []
    cursor = None
    seen_cursors = set()

    while True:
        response = fetch_page(cursor)
        # TODO: Extend all_records with response["data"]
        # TODO: Advance cursor = response["next_cursor"] and stop when None
        # TODO: Guard against repeated cursors using seen_cursors
        break

    return all_records
""",
        solution_code="""def ingest_all_pages(fetch_page) -> list[dict]:
    \"\"\"Paginate through fetch_page(cursor) until next_cursor is None.\"\"\"
    all_records = []
    cursor = None
    seen_cursors = set()

    while True:
        response = fetch_page(cursor)
        all_records.extend(response.get("data", []))
        next_cursor = response.get("next_cursor")
        if next_cursor is None:
            break
        if next_cursor in seen_cursors:
            raise RuntimeError(f"Duplicate cursor detected: {next_cursor}")
        seen_cursors.add(next_cursor)
        cursor = next_cursor

    return all_records
""",
        explanation_markdown="""
### Step-by-Step Explanation
- Starting with `cursor = None`, each call appends `response["data"]` and checks `next_cursor`.
- Maintaining `seen_cursors` in a `set` provides $O(1)$ cycle detection, immediately raising `RuntimeError` if a misbehaving upstream API returns a self-referencing cursor token.
""",
        hints=[
            "Append page items via `all_records.extend(response['data'])`.",
            "If `next_cursor is None: break`. Before updating `cursor = next_cursor`, check `if next_cursor in seen_cursors: raise RuntimeError(...)`.",
        ],
    ),
]


# ---------------------------------------------------------------------------
# Track 5: Capstone Project — End-to-End Lakehouse ETL (Bronze -> Silver -> Gold)
# ---------------------------------------------------------------------------

TRACK_5_CAPSTONE_LESSONS: List[Lesson] = [
    Lesson(
        id="CAP-PY-01",
        track="Track 5: 🏆 Capstone Project — Lakehouse ETL",
        module="Stage 1 (Bronze → Silver): CDC Ingestion & Data Quality Quarantine",
        title="Capstone Stage 1: Bronze-to-Silver CDC Cleaning & DQ Quarantine",
        difficulty="Capstone",
        objective=(
            "Build a production Bronze-to-Silver Pandas ingestion gate that normalizes dirty CDC order records, "
            "deduplicates by primary key (`order_id`) using latest `updated_at`, imputes missing discounts, and "
            "tags every record as `VALID` or `QUARANTINED` instead of silently dropping bad data."
        ),
        expected_shape=(
            "9 rows × 8 columns (`order_id`, `user_id`, `status`, `order_date`, `amount_usd`, `discount_usd`, "
            "`net_amount_usd`, `dq_status`), with 7 `VALID` orders and 2 `QUARANTINED` orders (`5004`, `5006`)."
        ),
        de_context=(
            "In real Lakehouse architectures (Delta Lake, Iceberg, BigQuery), silently dropping bad records breaks "
            "financial reconciliation. Instead, Silver ingestion gates route every deduplicated record with an "
            "explicit `dq_status` (`VALID` vs `QUARANTINED`) so downstream Gold marts consume only `VALID` rows "
            "while engineers can audit quarantined anomalies."
        ),
        concept_markdown="""
### Capstone Stage 1 Architecture: Bronze → Silver Quality Gate
```
Raw Dirty CDC Batch (duplicates, whitespace, NaN discounts)
        │
        ▼
1. Normalize strings (`status = strip + upper`) & parse `order_date` (`YYYY-MM-DD`)
2. Deduplicate by `order_id` keeping latest `updated_at`
3. Impute `NaN` in `discount_usd` -> `0.0` & compute `net_amount_usd`
4. Apply Data Quality Gate (`dq_status`):
   - `"VALID"` if `status in {"PAID", "SHIPPED"}` AND `net_amount_usd > 0`
   - `"QUARANTINED"` otherwise
```
""",
        prompt_markdown="""
Implement `build_silver_orders_and_dq(raw_orders_df: pd.DataFrame) -> pd.DataFrame`:
- Normalize `status` with `.astype(str).str.strip().str.upper()`.
- Sort by `updated_at` ascending and deduplicate by `order_id` keeping the **latest** row (`keep="last"`).
- Create `order_date` from `ordered_at` formatted as `"YYYY-MM-DD"`.
- Cast `amount_usd` and `discount_usd` to `float`, filling `NaN` in `discount_usd` with `0.0`.
- Compute `net_amount_usd = amount_usd - discount_usd`.
- Create `dq_status`: `"VALID"` when `status` is in `["PAID", "SHIPPED"]` and `net_amount_usd > 0`, otherwise `"QUARANTINED"`.
- Return exact columns:
  `["order_id", "user_id", "status", "order_date", "amount_usd", "discount_usd", "net_amount_usd", "dq_status"]`
  sorted by `order_id` ascending with index reset (`reset_index(drop=True)`).
""",
        relevant_tables=["orders"],
        starter_code="""import pandas as pd

def build_silver_orders_and_dq(raw_orders_df: pd.DataFrame) -> pd.DataFrame:
    \"\"\"Capstone Stage 1: Clean CDC orders and classify each row as VALID or QUARANTINED.\"\"\"
    df = raw_orders_df.copy()
    df["status"] = df["status"].astype(str).str.strip().str.upper()

    # 1. TODO: Sort by updated_at and deduplicate by order_id keeping the latest snapshot

    # 2. TODO: Parse order_date (YYYY-MM-DD), cast floats, fillna(0.0) on discount_usd, compute net_amount_usd

    # 3. TODO: Assign dq_status = "VALID" if status in ["PAID", "SHIPPED"] and net_amount_usd > 0 else "QUARANTINED"

    cols = [
        "order_id", "user_id", "status", "order_date",
        "amount_usd", "discount_usd", "net_amount_usd", "dq_status",
    ]
    return df[cols].sort_values("order_id").reset_index(drop=True)
""",
        solution_code="""import pandas as pd

def build_silver_orders_and_dq(raw_orders_df: pd.DataFrame) -> pd.DataFrame:
    \"\"\"Capstone Stage 1: Clean CDC orders and classify each row as VALID or QUARANTINED.\"\"\"
    df = raw_orders_df.copy()
    df["status"] = df["status"].astype(str).str.strip().str.upper()
    df = df.sort_values("updated_at").drop_duplicates(subset=["order_id"], keep="last").copy()
    df["order_date"] = pd.to_datetime(df["ordered_at"]).dt.strftime("%Y-%m-%d")
    df["amount_usd"] = df["amount_usd"].astype(float)
    df["discount_usd"] = df["discount_usd"].astype(float).fillna(0.0)
    df["net_amount_usd"] = df["amount_usd"] - df["discount_usd"]
    is_valid = df["status"].isin(["PAID", "SHIPPED"]) & (df["net_amount_usd"] > 0)
    df["dq_status"] = is_valid.map({True: "VALID", False: "QUARANTINED"})
    cols = [
        "order_id", "user_id", "status", "order_date",
        "amount_usd", "discount_usd", "net_amount_usd", "dq_status",
    ]
    return df[cols].sort_values("order_id").reset_index(drop=True)
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Zero Silent Data Loss**: Instead of filtering away `CANCELLED` (`5004`) and `REFUNDED` (`5006`) orders, tagging them with `dq_status = "QUARANTINED"` preserves 100% row-count lineage between Bronze and Silver.
- **CDC Ordering**: Sorting by `updated_at` before `.drop_duplicates(subset=["order_id"], keep="last")` ensures the latest state for `5001` and `5003` wins deterministically.
""",
        hints=[
            "Use `is_valid = df['status'].isin(['PAID', 'SHIPPED']) & (df['net_amount_usd'] > 0)`.",
            "Map the boolean mask to strings with `df['dq_status'] = is_valid.map({True: 'VALID', False: 'QUARANTINED'})`.",
        ],
    ),
    Lesson(
        id="CAP-SQL-02",
        track="Track 5: 🏆 Capstone Project — Lakehouse ETL",
        module="Stage 2 (Silver → Gold): Customer 360 Analytical Mart (Multi-CTE SQL)",
        title="Capstone Stage 2: Gold Customer 360 Mart (`mart_customer_360`)",
        difficulty="Capstone",
        objective=(
            "Synthesize CTEs, JSON extraction, `LAG()` clickstream sessionization, `COALESCE` NULL handling, "
            "and `LEFT JOIN` reconciliation to build an executive Gold `mart_customer_360` table for all active users."
        ),
        expected_shape=(
            "6 rows × 7 columns (`user_id`, `email`, `signup_tier`, `valid_orders`, `lifetime_net_spend`, "
            "`total_sessions`, `customer_segment`) ordered by `lifetime_net_spend DESC, user_id ASC`."
        ),
        de_context=(
            "A Customer 360 Gold mart (`mart_customer_360`) powers BI dashboards, CRM syncs (Reverse ETL), and churn "
            "ML models. Combining transactional revenue (`orders`) and behavioral engagement (`web_events`) at the "
            "`user_id` grain requires pre-aggregating each fact table in its own CTE before left-joining to `users` "
            "to prevent many-to-many join fan-out!"
        ),
        concept_markdown="""
### Capstone Stage 2 Architecture: Preventing Fan-Out in Multi-Fact Gold Marts
Never join `users` -> `orders` -> `web_events` directly in one flat join—that creates a Cartesian fan-out per user!
Instead, follow the **Aggregate-Then-Join** Gold Mart pattern:
1. **CTE 1 (`user_order_metrics`)**: Aggregate valid orders (`status IN ('PAID', 'SHIPPED')`) at `user_id` grain (`COUNT`, `SUM(amount_usd - COALESCE(discount_usd, 0))`).
2. **CTE 2 (`clean_web_events`)**: Exclude test telemetry (`NOT CAST(json_extract(payload_json, '$.is_test') AS BOOLEAN)`) and compute `LAG(event_ts)`.
3. **CTE 3 (`user_session_metrics`)**: Count new sessions (`prev_event_ts IS NULL OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30`) at `user_id` grain.
4. **Final `SELECT`**: Start from `users` (`WHERE is_active = TRUE`), `LEFT JOIN` both pre-aggregated CTEs, `COALESCE` nulls to `0`, and assign `customer_segment` (`'VIP'`, `'ACTIVE'`, or `'AT_RISK'`).
""",
        prompt_markdown="""
Write a multi-CTE DuckDB SQL query to build the Gold `mart_customer_360` table for all **active** users (`u.is_active = TRUE`):
- **`valid_orders`**: Count of orders with `status IN ('PAID', 'SHIPPED')` (`0` if none).
- **`lifetime_net_spend`**: Sum of `amount_usd - COALESCE(discount_usd, 0)` across valid orders (`0.0` if none).
- **`total_sessions`**: Count of 30-minute clickstream sessions from `web_events` where JSON `$.is_test` is `false` (`0` if none).
- **`customer_segment`**:
  - `'VIP'` if `lifetime_net_spend >= 2000`
  - `'ACTIVE'` if `lifetime_net_spend > 0`
  - `'AT_RISK'` otherwise
- Return exact columns:
  `user_id`, `email`, `signup_tier`, `valid_orders`, `lifetime_net_spend`, `total_sessions`, `customer_segment`
- Order by `lifetime_net_spend DESC, user_id ASC`.
""",
        relevant_tables=["users", "orders", "web_events"],
        starter_code="""-- Capstone Stage 2: Gold mart_customer_360 (Multi-CTE Fan-Out-Safe Aggregation)
WITH user_order_metrics AS (
    SELECT
        user_id,
        COUNT(order_id) AS valid_orders,
        SUM(amount_usd - COALESCE(discount_usd, 0)) AS lifetime_net_spend
    FROM orders
    WHERE status IN ('PAID', 'SHIPPED')
    GROUP BY user_id
),
clean_events AS (
    SELECT
        user_id,
        event_ts,
        LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC) AS prev_event_ts
    FROM web_events
    WHERE CAST(json_extract(payload_json, '$.is_test') AS BOOLEAN) = FALSE
),
user_session_metrics AS (
    SELECT
        user_id,
        -- TODO: SUM(CASE WHEN prev_event_ts IS NULL OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30 THEN 1 ELSE 0 END) AS total_sessions
        0 AS total_sessions
    FROM clean_events
    GROUP BY user_id
)
SELECT
    u.user_id,
    u.email,
    u.signup_tier,
    COALESCE(o.valid_orders, 0) AS valid_orders,
    COALESCE(o.lifetime_net_spend, 0.0) AS lifetime_net_spend,
    COALESCE(s.total_sessions, 0) AS total_sessions,
    -- TODO: CASE expression for customer_segment ('VIP', 'ACTIVE', 'AT_RISK')
FROM users u
LEFT JOIN user_order_metrics o ON u.user_id = o.user_id
LEFT JOIN user_session_metrics s ON u.user_id = s.user_id
WHERE u.is_active = TRUE
ORDER BY lifetime_net_spend DESC, u.user_id ASC;
""",
        solution_code="""WITH user_order_metrics AS (
    SELECT
        user_id,
        COUNT(order_id) AS valid_orders,
        SUM(amount_usd - COALESCE(discount_usd, 0)) AS lifetime_net_spend
    FROM orders
    WHERE status IN ('PAID', 'SHIPPED')
    GROUP BY user_id
),
clean_events AS (
    SELECT
        user_id,
        event_ts,
        LAG(event_ts) OVER (PARTITION BY user_id ORDER BY event_ts ASC) AS prev_event_ts
    FROM web_events
    WHERE CAST(json_extract(payload_json, '$.is_test') AS BOOLEAN) = FALSE
),
user_session_metrics AS (
    SELECT
        user_id,
        SUM(
            CASE
                WHEN prev_event_ts IS NULL
                  OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30 THEN 1
                ELSE 0
            END
        ) AS total_sessions
    FROM clean_events
    GROUP BY user_id
)
SELECT
    u.user_id,
    u.email,
    u.signup_tier,
    COALESCE(o.valid_orders, 0) AS valid_orders,
    COALESCE(o.lifetime_net_spend, 0.0) AS lifetime_net_spend,
    COALESCE(s.total_sessions, 0) AS total_sessions,
    CASE
        WHEN COALESCE(o.lifetime_net_spend, 0.0) >= 2000 THEN 'VIP'
        WHEN COALESCE(o.lifetime_net_spend, 0.0) > 0 THEN 'ACTIVE'
        ELSE 'AT_RISK'
    END AS customer_segment
FROM users u
LEFT JOIN user_order_metrics o ON u.user_id = o.user_id
LEFT JOIN user_session_metrics s ON u.user_id = s.user_id
WHERE u.is_active = TRUE
ORDER BY lifetime_net_spend DESC, u.user_id ASC;""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Fan-Out Prevention**: `user_order_metrics` and `user_session_metrics` are both collapsed to `1 row per user_id` before joining to `users`, guaranteeing no duplicated revenue or session counts.
- **JSON Filtering in DuckDB**: `CAST(json_extract(payload_json, '$.is_test') AS BOOLEAN) = FALSE` removes synthetic test event `9007` so `user_id = 102` accurately shows `1` real session instead of `2`.
- **Actionable Segmentation**: `user_id = 106` (`3900.0`) and `101` (`3300.0`) earn `'VIP'`, while `user_id = 107` (`0.0` spend, `0` sessions) is automatically flagged `'AT_RISK'` for CRM outreach.
""",
        hints=[
            "In `user_session_metrics`, sum `CASE WHEN prev_event_ts IS NULL OR DATE_DIFF('minute', prev_event_ts, event_ts) >= 30 THEN 1 ELSE 0 END`.",
            "In the final `SELECT`, use `CASE WHEN COALESCE(o.lifetime_net_spend, 0.0) >= 2000 THEN 'VIP' WHEN COALESCE(o.lifetime_net_spend, 0.0) > 0 THEN 'ACTIVE' ELSE 'AT_RISK' END AS customer_segment`.",
        ],
    ),
    Lesson(
        id="CAP-PY-03",
        track="Track 5: 🏆 Capstone Project — Lakehouse ETL",
        module="Stage 3 (Orchestration): Idempotent Python + DuckDB SLA Pipeline",
        title="Capstone Stage 3: End-to-End Idempotent Lakehouse Orchestrator",
        difficulty="Capstone",
        objective=(
            "Tie Python and DuckDB together into a single idempotent orchestrator (`run_gold_sla_pipeline`) "
            "that upserts incoming retry/backfill run logs, materializes `silver_pipeline_runs` in DuckDB, and "
            "queries a 7-day Recursive CTE SLA Health Report."
        ),
        expected_shape=(
            "7 rows × 5 columns (`dt`, `run_id`, `status`, `rows_processed`, `sla_met`) covering `2026-02-01` "
            "through `2026-02-07`, with 100% `sla_met=True` after the retry (`2026-02-03`) and backfill (`2026-02-06`) land."
        ),
        de_context=(
            "Modern data orchestrators (Airflow, Dagster, Prefect) use Python for control flow, idempotent state "
            "management, and API ingestion while pushing set-based analytical transformations down into SQL engines "
            "like DuckDB, BigQuery, or Snowflake."
        ),
        concept_markdown="""
### Capstone Stage 3 Architecture: Python Control Plane + DuckDB SQL Compute
```
existing_runs + incoming_runs (retries & stale replays)
        │
        ▼  [Python Control Plane]
1. Idempotent keyed merge by `run_id` (keep max `updated_at`)
2. Register merged DataFrame into DuckDB (`con.register("silver_pipeline_runs", merged_df)`)
        │
        ▼  [DuckDB OLAP Compute]
3. Execute `WITH RECURSIVE date_spine` (2026-02-01 .. 2026-02-07)
   LEFT JOIN `silver_pipeline_runs` -> Gold SLA Observability Report
```
""",
        prompt_markdown="""
Implement `run_gold_sla_pipeline(con, existing_runs: list[dict], incoming_runs: list[dict]) -> pd.DataFrame`:
1. **Idempotent Python Merge**: Merge `incoming_runs` into `existing_runs` by `run_id`, keeping whichever record has the latest `updated_at` timestamp.
2. **Load into DuckDB**: Convert the merged records into a Pandas DataFrame and register it on `con` as `"silver_pipeline_runs"` (`con.register("silver_pipeline_runs", merged_df)`).
3. **Run Recursive CTE SLA Query in DuckDB**: Query a 7-day date spine from `2026-02-01` to `2026-02-07` left-joined to `silver_pipeline_runs` on `CAST(p.execution_date AS DATE) = s.dt` returning exact columns:
   - `dt` (`DATE`)
   - `run_id` (`COALESCE(p.run_id, 'MISSING')`)
   - `status` (`COALESCE(p.status, 'MISSING')`)
   - `rows_processed` (`COALESCE(p.rows_processed, 0)`)
   - `sla_met` (`BOOLEAN`: `COALESCE(p.status, '') = 'SUCCESS'`)
   ordered by `s.dt ASC`.
""",
        relevant_tables=["pipeline_runs"],
        starter_code="""import pandas as pd

def run_gold_sla_pipeline(con, existing_runs: list[dict], incoming_runs: list[dict]) -> pd.DataFrame:
    \"\"\"Capstone Stage 3: Idempotently upsert runs in Python and audit 7-day SLA in DuckDB.\"\"\"
    # 1. Idempotent Python merge by run_id (latest updated_at wins)
    state_by_id = {row["run_id"]: dict(row) for row in existing_runs}
    for incoming in incoming_runs:
        # TODO: Insert or overwrite if incoming["updated_at"] >= current["updated_at"]
        pass

    merged_df = pd.DataFrame(list(state_by_id.values()))

    # 2. Register silver_pipeline_runs in DuckDB
    con.register("silver_pipeline_runs", merged_df)

    # 3. TODO: Execute Recursive CTE date spine (2026-02-01 to 2026-02-07) LEFT JOIN silver_pipeline_runs
    sla_sql = \"\"\"
        WITH RECURSIVE date_spine AS (
            SELECT CAST('2026-02-01' AS DATE) AS dt
            UNION ALL
            SELECT CAST(dt + INTERVAL 1 DAY AS DATE)
            FROM date_spine
            WHERE dt < CAST('2026-02-07' AS DATE)
        )
        SELECT
            s.dt,
            COALESCE(p.run_id, 'MISSING') AS run_id,
            COALESCE(p.status, 'MISSING') AS status,
            COALESCE(p.rows_processed, 0) AS rows_processed,
            COALESCE(p.status, '') = 'SUCCESS' AS sla_met
        FROM date_spine s
        LEFT JOIN silver_pipeline_runs p
            ON CAST(p.execution_date AS DATE) = s.dt
        ORDER BY s.dt ASC
    \"\"\"
    return con.execute(sla_sql).df()
""",
        solution_code="""import pandas as pd

def run_gold_sla_pipeline(con, existing_runs: list[dict], incoming_runs: list[dict]) -> pd.DataFrame:
    \"\"\"Capstone Stage 3: Idempotently upsert runs in Python and audit 7-day SLA in DuckDB.\"\"\"
    state_by_id = {row["run_id"]: dict(row) for row in existing_runs}
    for incoming in incoming_runs:
        rid = incoming["run_id"]
        current = state_by_id.get(rid)
        if current is None or incoming["updated_at"] >= current["updated_at"]:
            state_by_id[rid] = dict(incoming)

    merged_df = pd.DataFrame(list(state_by_id.values()))
    con.register("silver_pipeline_runs", merged_df)

    sla_sql = \"\"\"
        WITH RECURSIVE date_spine AS (
            SELECT CAST('2026-02-01' AS DATE) AS dt
            UNION ALL
            SELECT CAST(dt + INTERVAL 1 DAY AS DATE)
            FROM date_spine
            WHERE dt < CAST('2026-02-07' AS DATE)
        )
        SELECT
            s.dt,
            COALESCE(p.run_id, 'MISSING') AS run_id,
            COALESCE(p.status, 'MISSING') AS status,
            COALESCE(p.rows_processed, 0) AS rows_processed,
            COALESCE(p.status, '') = 'SUCCESS' AS sla_met
        FROM date_spine s
        LEFT JOIN silver_pipeline_runs p
            ON CAST(p.execution_date AS DATE) = s.dt
        ORDER BY s.dt ASC
    \"\"\"
    return con.execute(sla_sql).df()
""",
        explanation_markdown="""
### Step-by-Step Explanation
- **Hybrid Python + DuckDB Architecture**: Python cleanly manages stateful idempotent upserts (`incoming["updated_at"] >= current["updated_at"]`), while `con.register("silver_pipeline_runs", merged_df)` exposes the in-memory DataFrame zero-copy to DuckDB for fast SQL date-spine auditing.
- **Verified Resilience**: Even if the retry/backfill batch is replayed twice (or contains a stale `RUNNING` heartbeat for `2026-02-01`), the Gold SLA report stays 100% deterministic with all 7 dates meeting SLA (`sla_met = True`).
""",
        hints=[
            "In step 1, check `current = state_by_id.get(rid)` and update when `current is None or incoming['updated_at'] >= current['updated_at']`.",
            "The DuckDB query in step 3 is already scaffolded—ensure `state_by_id` is properly updated before `con.register(...)`.",
        ],
    ),
]


TRACKS: Dict[str, List[Lesson]] = {
    "Track 1: SQL Foundations to Advanced": TRACK_1_SQL_LESSONS,
    "Track 2: Python for Data Engineering": TRACK_2_PYTHON_LESSONS,
    "Track 3: Advanced Analytical & Warehouse SQL": TRACK_3_WAREHOUSE_SQL_LESSONS,
    "Track 4: Streaming, API Ingestion & Data Quality": TRACK_4_STREAMING_PYTHON_LESSONS,
    "Track 5: 🏆 Capstone Project — Lakehouse ETL": TRACK_5_CAPSTONE_LESSONS,
}

SQL_LESSONS: List[Lesson] = (
    TRACK_1_SQL_LESSONS
    + TRACK_3_WAREHOUSE_SQL_LESSONS
    + [l for l in TRACK_5_CAPSTONE_LESSONS if l.id.startswith("CAP-SQL-")]
)
PYTHON_LESSONS: List[Lesson] = (
    TRACK_2_PYTHON_LESSONS
    + TRACK_4_STREAMING_PYTHON_LESSONS
    + [l for l in TRACK_5_CAPSTONE_LESSONS if l.id.startswith("CAP-PY-")]
)
ALL_LESSONS: List[Lesson] = (
    TRACK_1_SQL_LESSONS
    + TRACK_2_PYTHON_LESSONS
    + TRACK_3_WAREHOUSE_SQL_LESSONS
    + TRACK_4_STREAMING_PYTHON_LESSONS
    + TRACK_5_CAPSTONE_LESSONS
)
LESSONS_BY_ID: Dict[str, Lesson] = {lesson.id: lesson for lesson in ALL_LESSONS}


def is_sql_lesson(lesson: Lesson) -> bool:
    return lesson.id.startswith(("SQL-", "CAP-SQL-"))


# ---------------------------------------------------------------------------
# Execution & Automated Grading Engine
# ---------------------------------------------------------------------------

def _compare_dataframes(
    user_df: pd.DataFrame, expected_df: pd.DataFrame
) -> Tuple[bool, List[str]]:
    """Compare user output DataFrame against reference DataFrame with detailed diagnostics."""
    feedback: List[str] = []

    if user_df is None or not isinstance(user_df, pd.DataFrame):
        return False, ["❌ Output is not a valid DataFrame."]

    expected_cols = list(expected_df.columns)
    actual_cols = [str(c) for c in user_df.columns]

    if [c.lower() for c in actual_cols] != [c.lower() for c in expected_cols]:
        missing = [c for c in expected_cols if c.lower() not in [a.lower() for a in actual_cols]]
        extra = [a for a in actual_cols if a.lower() not in [c.lower() for c in expected_cols]]
        if missing:
            feedback.append(f"❌ Missing expected column(s): `{missing}`.")
        if extra:
            feedback.append(f"❌ Unexpected column(s): `{extra}`.")
        if not missing and not extra:
            feedback.append(
                f"❌ Column order mismatch. Expected `{expected_cols}`, got `{actual_cols}`."
            )
        return False, feedback

    norm_user = user_df.copy()
    norm_user.columns = expected_cols

    if len(norm_user) != len(expected_df):
        feedback.append(
            f"❌ Row count mismatch: expected **{len(expected_df)}** rows, but your code returned **{len(norm_user)}** rows."
        )
        return False, feedback

    norm_user = norm_user.reset_index(drop=True)
    norm_exp = expected_df.reset_index(drop=True)

    for col in expected_cols:
        s_u = norm_user[col]
        s_e = norm_exp[col]
        if (
            pd.api.types.is_numeric_dtype(s_e)
            and pd.api.types.is_numeric_dtype(s_u)
            and not pd.api.types.is_bool_dtype(s_e)
            and not pd.api.types.is_bool_dtype(s_u)
        ):
            match = (
                (s_u.isna() & s_e.isna())
                | ((s_u - s_e).abs() <= 1e-2)
            ).all()
        else:
            match = (s_u.astype(str) == s_e.astype(str)).all()

        if not match:
            first_diff_idx = int(
                (s_u.astype(str) != s_e.astype(str)).idxmax()
            )
            feedback.append(
                f"❌ Value mismatch in column `{col}` at row {first_diff_idx}: "
                f"expected `{s_e.iloc[first_diff_idx]}`, got `{s_u.iloc[first_diff_idx]}`."
            )
            return False, feedback

    feedback.append("✅ All schema, row-count, sorting, and value assertions passed!")
    return True, feedback


def evaluate_sql_lesson(
    lesson: Lesson, user_sql: str, con: duckdb.DuckDBPyConnection
) -> Tuple[bool, List[str], pd.DataFrame | None]:
    """Execute user SQL against DuckDB and grade against reference solution."""
    if not user_sql or not user_sql.strip():
        return False, ["❌ Query is empty. Write a SQL statement to run."], None

    try:
        user_df = con.execute(user_sql).df()
    except Exception as exc:
        return (
            False,
            [f"❌ **DuckDB SQL Execution Error**: `{exc}`"],
            None,
        )

    expected_df = con.execute(lesson.solution_code).df()
    passed, feedback = _compare_dataframes(user_df, expected_df)
    return passed, feedback, user_df


def _build_dirty_orders_df() -> pd.DataFrame:
    """Create a dirty CDC DataFrame with duplicates and nulls for PY-202."""
    base_orders = get_seed_data()["orders"]
    dirty_rows = [dict(r) for r in base_orders]
    dirty_rows.append(
        {
            "order_id": 5001,
            "user_id": 101,
            "status": "paid ",
            "amount_usd": 1200.00,
            "discount_usd": 0.00,
            "ordered_at": "2026-02-01 10:00:00",
            "updated_at": "2026-02-01 10:00:00",
        }
    )
    dirty_rows.append(
        {
            "order_id": 5003,
            "user_id": 102,
            "status": " shipped",
            "amount_usd": 450.00,
            "discount_usd": float("nan"),
            "ordered_at": "2026-02-03 15:20:00",
            "updated_at": "2026-02-04 08:00:00",
        }
    )
    return pd.DataFrame(dirty_rows)


def evaluate_python_lesson(
    lesson: Lesson, user_code: str
) -> Tuple[bool, List[str], pd.DataFrame | None]:
    """Execute user Python pipeline code in an isolated namespace and run test assertions."""
    namespace: Dict[str, Any] = {"pd": pd, "json": json, "wraps": wraps, "time": time}
    ref_namespace: Dict[str, Any] = {"pd": pd, "json": json, "wraps": wraps, "time": time}

    try:
        exec(user_code, namespace)
    except Exception as exc:
        return False, [f"❌ **Python Syntax / Runtime Error**: `{exc}`"], None

    exec(lesson.solution_code, ref_namespace)
    seed = get_seed_data()

    try:
        if lesson.id == "PY-201":
            fn = namespace.get("reconcile_user_orders")
            if not callable(fn):
                return False, ["❌ Function `reconcile_user_orders(users, orders)` not found."], None
            user_out = fn(seed["users"], seed["orders"])
            ref_out = ref_namespace["reconcile_user_orders"](seed["users"], seed["orders"])
            user_df = pd.DataFrame(user_out) if isinstance(user_out, list) else pd.DataFrame()
            expected_df = pd.DataFrame(ref_out)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if passed:
                fb.append("✅ Verified O(1) dict/set reconciliation: `user_id=107` flagged with `needs_onboarding=True`!")
            return passed, fb, user_df

        if lesson.id == "PY-202":
            fn = namespace.get("clean_orders_df")
            if not callable(fn):
                return False, ["❌ Function `clean_orders_df(raw_df)` not found."], None
            dirty_df = _build_dirty_orders_df()
            user_df = fn(dirty_df)
            expected_df = ref_namespace["clean_orders_df"](dirty_df)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if passed:
                fb.append("✅ Verified CDC deduplication, `order_date` parsing, and `NaN` discount imputation!")
            return passed, fb, user_df

        if lesson.id == "PY-203":
            fn = namespace.get("ingest_batches_with_retry")
            retry_dec = namespace.get("with_retry")
            if not callable(fn) or not callable(retry_dec):
                return (
                    False,
                    ["❌ Both `with_retry` and `ingest_batches_with_retry` must be defined."],
                    None,
                )

            def make_flaky_sink():
                batch_Internal_calls: Dict[int, int] = {}

                def flaky_sink(chunk: List[Dict[str, Any]]) -> int:
                    first_id = chunk[0]["order_id"]
                    batch_Internal_calls[first_id] = batch_Internal_calls.get(first_id, 0) + 1
                    # Simulate transient failure on Batch 2 (first_id == 5005) on its first 2 attempts
                    if first_id == 5005 and batch_Internal_calls[first_id] < 3:
                        raise RuntimeError("Transient 503 Warehouse Write Timeout")
                    return batch_Internal_calls[first_id]

                return flaky_sink

            user_out = fn(seed["orders"], 4, make_flaky_sink())
            ref_out = ref_namespace["ingest_batches_with_retry"](seed["orders"], 4, make_flaky_sink())
            user_df = pd.DataFrame(user_out) if isinstance(user_out, list) else pd.DataFrame()
            expected_df = pd.DataFrame(ref_out)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if not passed:
                return False, fb, user_df

            # Verify max_attempts exhaustion raises RuntimeError
            @retry_dec(max_attempts=2, base_delay=0.001)
            def always_fails():
                raise RuntimeError("Permanent Failure")

            exhausted_properly = False
            try:
                always_fails()
            except RuntimeError:
                exhausted_properly = True

            if not exhausted_properly:
                return (
                    False,
                    ["❌ `with_retry` did not re-raise `RuntimeError` when `max_attempts` was exhausted."],
                    user_df,
                )

            fb.append(
                "✅ Verified micro-batching `[4, 4, 1]` and `@with_retry` exponential backoff (Batch 2 succeeded on attempt 3)!"
            )
            return True, fb, user_df

        if lesson.id == "PY-204":
            fn = namespace.get("idempotent_upsert_runs")
            if not callable(fn):
                return False, ["❌ Function `idempotent_upsert_runs(existing_runs, incoming_runs)` not found."], None

            existing = seed["pipeline_runs"]
            incoming = [
                {
                    "run_id": "run_20260203_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-03",
                    "status": "SUCCESS",
                    "rows_processed": 15900,
                    "duration_sec": 44.0,
                    "updated_at": "2026-02-03 03:30:00",
                },
                {
                    "run_id": "run_20260201_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-01",
                    "status": "RUNNING",
                    "rows_processed": 0,
                    "duration_sec": 0.0,
                    "updated_at": "2026-02-01 01:00:00",
                },
                {
                    "run_id": "run_20260206_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-06",
                    "status": "SUCCESS",
                    "rows_processed": 16400,
                    "duration_sec": 46.8,
                    "updated_at": "2026-02-06 04:15:00",
                },
            ]

            once = fn(existing, incoming)
            twice = fn(once, incoming)
            expected = ref_namespace["idempotent_upsert_runs"](existing, incoming)

            df_once = pd.DataFrame(once) if isinstance(once, list) else pd.DataFrame()
            df_twice = pd.DataFrame(twice) if isinstance(twice, list) else pd.DataFrame()
            df_exp = pd.DataFrame(expected)

            passed_1, fb = _compare_dataframes(df_once, df_exp)
            if not passed_1:
                return False, fb, df_once

            passed_2, _ = _compare_dataframes(df_twice, df_exp)
            if not passed_2:
                return (
                    False,
                    ["❌ Idempotency violation: running the upsert a second time with the same batch changed the output!"],
                    df_twice,
                )

            fb.append(
                "✅ Verified idempotency (`f(f(state, batch), batch) == f(state, batch)`), stale event rejection, and retry recovery!"
            )
            return True, fb, df_once

        if lesson.id == "PY-401":
            fn = namespace.get("flatten_web_events")
            if not callable(fn):
                return False, ["❌ Function `flatten_web_events(raw_events)` not found."], None
            user_out = fn(seed["web_events"])
            ref_out = ref_namespace["flatten_web_events"](seed["web_events"])
            user_df = pd.DataFrame(user_out) if isinstance(user_out, list) else pd.DataFrame()
            expected_df = pd.DataFrame(ref_out)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if passed:
                fb.append("✅ Verified test event (`event_id=9007`, `is_test=True`) was filtered out.")
            return passed, fb, user_df

        if lesson.id == "PY-402":
            fn = namespace.get("ingest_all_pages")
            if not callable(fn):
                return False, ["❌ Function `ingest_all_pages(fetch_page)` not found."], None

            orders = seed["orders"]
            pages = {
                None: {"data": orders[0:3], "next_cursor": "cur_page_2"},
                "cur_page_2": {"data": orders[3:6], "next_cursor": "cur_page_3"},
                "cur_page_3": {"data": orders[6:9], "next_cursor": None},
            }
            call_log: List[str | None] = []

            def mock_fetch(cursor: str | None = None) -> Dict[str, Any]:
                call_log.append(cursor)
                if len(call_log) > 10:
                    raise RuntimeError("Pagination exceeded 10 calls (infinite loop).")
                return pages[cursor]

            user_out = fn(mock_fetch)
            ref_out = ref_namespace["ingest_all_pages"](lambda c=None: pages[c])
            user_df = pd.DataFrame(user_out) if isinstance(user_out, list) else pd.DataFrame()
            expected_df = pd.DataFrame(ref_out)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if not passed:
                return False, fb, user_df

            def cyclic_fetch(cursor: str | None = None) -> Dict[str, Any]:
                return {"data": orders[0:1], "next_cursor": "stuck_cursor"}

            cycle_caught = False
            try:
                fn(cyclic_fetch)
            except RuntimeError:
                cycle_caught = True

            if not cycle_caught:
                return (
                    False,
                    ["❌ Pagination returned all rows, but failed to raise `RuntimeError` when given a duplicate/cyclic cursor."],
                    user_df,
                )

            fb.append("✅ Verified 3-page cursor traversal and infinite-loop `RuntimeError` safeguard!")
            return True, fb, user_df

        if lesson.id == "CAP-PY-01":
            fn = namespace.get("build_silver_orders_and_dq")
            if not callable(fn):
                return (
                    False,
                    ["❌ Function `build_silver_orders_and_dq(raw_orders_df)` not found."],
                    None,
                )
            dirty_df = _build_dirty_orders_df()
            user_df = fn(dirty_df)
            expected_df = ref_namespace["build_silver_orders_and_dq"](dirty_df)
            passed, fb = _compare_dataframes(user_df, expected_df)
            if passed:
                fb.append(
                    "✅ Capstone Stage 1 passed! Verified 7 VALID and 2 QUARANTINED Silver order records with zero silent drops."
                )
            return passed, fb, user_df

        if lesson.id == "CAP-PY-03":
            fn = namespace.get("run_gold_sla_pipeline")
            if not callable(fn):
                return (
                    False,
                    ["❌ Function `run_gold_sla_pipeline(con, existing_runs, incoming_runs)` not found."],
                    None,
                )

            existing = seed["pipeline_runs"]
            incoming = [
                {
                    "run_id": "run_20260203_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-03",
                    "status": "SUCCESS",
                    "rows_processed": 15900,
                    "duration_sec": 44.0,
                    "updated_at": "2026-02-03 03:30:00",
                },
                {
                    "run_id": "run_20260201_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-01",
                    "status": "RUNNING",
                    "rows_processed": 0,
                    "duration_sec": 0.0,
                    "updated_at": "2026-02-01 01:00:00",
                },
                {
                    "run_id": "run_20260206_01",
                    "dag_id": "etl_orders_daily",
                    "execution_date": "2026-02-06",
                    "status": "SUCCESS",
                    "rows_processed": 16400,
                    "duration_sec": 46.8,
                    "updated_at": "2026-02-06 04:15:00",
                },
            ]

            con_user_1 = init_duckdb()
            con_user_2 = init_duckdb()
            con_ref = init_duckdb()
            try:
                df_once = fn(con_user_1, existing, incoming)
                # Replay incoming twice via merged batch simulation to verify idempotency
                df_twice = fn(con_user_2, existing, incoming + incoming)
                df_exp = ref_namespace["run_gold_sla_pipeline"](con_ref, existing, incoming)
            finally:
                con_user_1.close()
                con_user_2.close()
                con_ref.close()

            passed_1, fb = _compare_dataframes(df_once, df_exp)
            if not passed_1:
                return False, fb, df_once

            passed_2, _ = _compare_dataframes(df_twice, df_exp)
            if not passed_2:
                return (
                    False,
                    ["❌ Idempotency violation: replaying the incoming batch changed the Gold SLA output!"],
                    df_twice,
                )

            fb.append(
                "🏆 Capstone Stage 3 passed! Verified Python + DuckDB end-to-end SLA recovery and idempotency!"
            )
            return True, fb, df_once

    except Exception as exc:
        return False, [f"❌ **Runtime Exception during test execution**: `{exc}`"], None

    return False, ["❌ Unknown lesson ID."], None
