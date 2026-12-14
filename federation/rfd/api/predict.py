"""
D7 / UC4: the federated D3 query as a REST API (CAI model fed-spend-api, project rsingh-fed-api).

The request's parameters go to Trino as BIND parameters (a prepared statement, EXECUTE ... USING),
never pasted into the SQL text:
  zone       one of North, South, East, West, Central, North-East      (default South)
  category   one category or a list of them                            (default D3's five)
  min_spend  minimum 90-day spend per customer, INR (0 = everyone)     (default 0)
  days       length of the rolling window ending at max(txn_date)      (default 90, 1-365)

The query is D3 (federation/rfd/d3_federated.sql): txn_fact on Iceberg joined with Oracle
FED_DEMO.CUSTOMER_PROFILE, so every call does the Oracle hop. Response: the rows, the Trino query
id and Trino's own timings (elapsed, queued, CPU), plus the model's wall time.

Identity: the model logs in to Trino as one PoC user (TRINO_USER / TRINO_PASSWORD in the model's
environment). The API caller is authenticated by CAI (the model access key, plus a CAI API key) but
that identity does NOT reach Trino or Ranger: every call is authorised, masked and audited as
TRINO_USER.

  local test:  set -a; source .env; set +a; python federation/rfd/api/predict.py '{"zone": "West"}'
"""
from __future__ import annotations

import json
import os
import sys
import time

try:
    import cml.models_v1 as models

    cml_model = models.cml_model
except ImportError:  # outside CAI
    def cml_model(fn):
        return fn

ZONES = ("North", "South", "East", "West", "Central", "North-East")
D3_CATEGORIES = ("GROCERY", "DINING", "TRAVEL", "ELECTRONICS", "APPAREL")
CATEGORY_OK = set("ABCDEFGHIJKLMNOPQRSTUVWXYZ_")

SQL = """
WITH bounds AS (
    SELECT max(txn_date) AS max_d FROM iceberg.rsingh_spend_anl_fed.txn_fact
),
cust AS (
    SELECT t.customer_id,
           sum(t.amount_inr)          AS spend_90d,
           count(*)                   AS txn_90d,
           count(DISTINCT t.category) AS categories_used
    FROM iceberg.rsingh_spend_anl_fed.txn_fact t
    CROSS JOIN bounds b
    WHERE t.txn_date > date_add('day', -CAST(? AS integer), b.max_d)
      AND t.txn_date <= b.max_d
      AND t.status = 'SUCCESS'
      AND t.zone = ?
      AND t.category IN ({cats})
    GROUP BY t.customer_id
    HAVING sum(t.amount_inr) >= CAST(? AS double)
),
tiered AS (
    SELECT customer_id, spend_90d, txn_90d, categories_used,
           CASE WHEN spend_90d >= 600000 THEN 'PLATINUM'
                WHEN spend_90d >= 210000 THEN 'GOLD'
                ELSE 'SILVER' END AS tier
    FROM cust
)
SELECT t.tier, p.segment, p.home_state,
       CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END AS residence,
       count(*)                         AS customers,
       sum(t.txn_90d)                   AS txns,
       round(sum(t.spend_90d), 2)       AS spend_90d,
       round(avg(t.spend_90d), 2)       AS avg_spend_per_customer,
       round(avg(t.categories_used), 2) AS avg_categories_used
FROM tiered t
JOIN oracle.fed_demo.customer_profile p ON p.customer_id = t.customer_id
GROUP BY t.tier, p.segment, p.home_state,
         CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END
ORDER BY t.tier, p.segment, p.home_state, residence
"""


def parse(args: dict) -> dict:
    """Validate the request; raise ValueError with a message the caller can act on."""
    args = args or {}
    zone = args.get("zone", "South")
    if zone not in ZONES:
        raise ValueError(f"zone must be one of {list(ZONES)}")
    cats = args.get("category", list(D3_CATEGORIES))
    cats = [cats] if isinstance(cats, str) else list(cats)
    if not cats or len(cats) > 20 or not all(isinstance(c, str) and c and set(c) <= CATEGORY_OK for c in cats):
        raise ValueError("category: 1-20 upper-case category names, e.g. GROCERY")
    days = int(args.get("days", 90))
    if not 1 <= days <= 365:
        raise ValueError("days must be 1-365")
    min_spend = float(args.get("min_spend", 0))
    if min_spend < 0:
        raise ValueError("min_spend must be >= 0")
    return {"zone": zone, "category": cats, "min_spend": min_spend, "days": days}


def connect():
    import trino
    from trino.auth import BasicAuthentication
    user = os.environ["TRINO_USER"]
    return trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ.get("TRINO_PORT", 443)),
                               http_scheme="https", user=user,
                               auth=BasicAuthentication(user, os.environ["TRINO_PASSWORD"]),
                               catalog="iceberg", schema="rsingh_spend_anl_fed", request_timeout=600,
                               source="rsingh-fed-api")


@cml_model
def predict(args):
    t0 = time.time()
    try:
        p = parse(args if isinstance(args, dict) else json.loads(args))
    except (ValueError, TypeError) as e:
        return {"error": str(e)}
    sql = SQL.replace("{cats}", ", ".join("?" for _ in p["category"]))
    binds = [p["days"], p["zone"], *p["category"], p["min_spend"]]
    cur = connect().cursor()
    try:
        cur.execute(sql, binds)
        rows = cur.fetchall()
    except Exception as e:  # noqa: BLE001  (returned to the caller, with the query id)
        return {"error": f"{type(e).__name__}: {str(e)[:300]}", "trino_query_id": cur.query_id, "params": p}
    st = cur.stats or {}
    return {
        "params": p,
        "trino_query_id": cur.query_id,
        "trino_user": os.environ["TRINO_USER"],
        "server": {"elapsed_ms": st.get("elapsedTimeMillis"), "queued_ms": st.get("queuedTimeMillis"),
                   "cpu_ms": st.get("cpuTimeMillis"), "processed_rows": st.get("processedRows"),
                   "processed_bytes": st.get("processedBytes")},
        "model_wall_ms": round((time.time() - t0) * 1000),
        "columns": [d[0] for d in cur.description],
        "row_count": len(rows),
        "rows": [[float(v) if hasattr(v, "as_tuple") else v for v in r] for r in rows],
    }


# Local test only. The CAI model runtime executes this file in a Jupyter kernel, where __name__ is also
# "__main__" and sys.argv holds the kernel's own arguments: without the ipykernel check the replica's start
# fails with JSONDecodeError and never leaves "deploying" (D7 attempts 1-9).
if __name__ == "__main__" and "ipykernel" not in sys.modules:
    out = predict(json.loads(sys.argv[1]) if len(sys.argv) > 1 else {})
    print(json.dumps({k: v for k, v in out.items() if k != "rows"} | {"first_rows": out.get("rows", [])[:3]},
                     indent=1, default=str))
