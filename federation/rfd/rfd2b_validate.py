#!/usr/bin/env python3
"""
RFD 2B step 2.6: validate the full txn_fact on Hive, Impala and Trino with the SAME SQL text.

  counts    count(*) per month == rows generated (txn_fact_manifest, latest fraction-1.0 run per month)
  shares    category shares within 2 points of the Spend-derived mix (gen_params.json: category_mix by
            city tier and segment, weighted by the tier weights of the cities and the segment mix).
            Pass/fail on Jan-2024, the month with no planted drift (t=0, not festive). Over all 36
            months CASH_WITHDRAWAL and P2P_TRANSFER move by design (story 3 ATM decline, UPI +18%/yr),
            so the full-table shares pass if the other 14 categories are within 2 points and those two
            moved in the planted direction.
  story1-3  each planted story visible with one query (DATA_STORIES.md)

  .venv/bin/python federation/rfd/rfd2b_validate.py impala|hive|trino|all
Writes logs/rfd2b_validate_<engine>_*.json (engine, query, runtime, result, pass).
"""
from __future__ import annotations

import json
import sys
import time
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
from run_uc2_uc3 import FED, HIVE_HOST, IMPALA_HOST, hs2, trino  # noqa: E402

PARAMS = HERE.parents[1] / "cde" / "jobs" / "fed" / "gen_params.json"
T = f"{FED}.txn_fact"
YM = "year(txn_date) * 100 + month(txn_date)"
Q = {
    "counts": f"SELECT {YM} AS ym, count(*) AS n FROM {T} GROUP BY {YM} ORDER BY ym",
    "manifest": f"SELECT txn_month, rows_generated, CAST(run_ts AS STRING) AS run_ts FROM {FED}.txn_fact_manifest WHERE fraction = 1.0",
    "shares": f"SELECT category, count(*) * 100.0 / sum(count(*)) OVER () AS pct FROM {T} GROUP BY category "
              f"ORDER BY category",
    "shares_2024_01": f"SELECT category, count(*) * 100.0 / sum(count(*)) OVER () AS pct FROM {T} "
                      f"WHERE txn_date >= DATE '2024-01-01' AND txn_date < DATE '2024-02-01' GROUP BY category "
                      f"ORDER BY category",
    # 1. UPI outage, Maharashtra, Aug-2025: the highest UPI failure rate by state and month
    "story1_upi_outage": f"SELECT state, {YM} AS ym, avg(CASE WHEN status = 'FAILED' THEN CAST(1 AS DOUBLE) ELSE 0 END) * 100 AS fail_pct "
                         f"FROM {T} WHERE channel LIKE 'UPI%' AND txn_date >= DATE '2025-06-01' "
                         f"AND txn_date < DATE '2025-11-01' GROUP BY state, {YM} ORDER BY fail_pct DESC LIMIT 3",
    # 2. festive travel, South zone, Oct-Nov: TRAVEL share by zone and month
    "story2_festive_travel": f"SELECT zone, month(txn_date) AS mo, sum(CASE WHEN category = 'TRAVEL' THEN 1 ELSE 0 END) * 100.0 "
                             f"/ count(*) AS travel_pct FROM {T} WHERE txn_date >= DATE '2025-08-01' "
                             f"AND txn_date < DATE '2026-01-01' GROUP BY zone, month(txn_date) ORDER BY zone, mo",
    # 3. ATM decline: ATM share of transactions per month over the 36 months
    "story3_atm_decline": f"SELECT {YM} AS ym, sum(CASE WHEN channel = 'ATM' THEN 1 ELSE 0 END) * 100.0 / count(*) AS atm_pct "
                          f"FROM {T} GROUP BY {YM} ORDER BY ym",
}


def expected_mix() -> dict[str, float]:
    p = json.loads(PARAMS.read_text())
    tier_w = defaultdict(float)
    for c in p["cities"]:
        tier_w[str(c["tier"])] += c["weight"]
    tot_t, tot_s = sum(tier_w.values()), sum(p["segment_mix"].values())
    mix = defaultdict(float)
    for tier, by_seg in p["category_mix"].items():
        for seg, cats in by_seg.items():
            w = tier_w[tier] / tot_t * p["segment_mix"].get(seg, 0) / tot_s
            for cat, share in cats.items():
                mix[cat] += w * share * 100
    return dict(mix)


def cursor(engine: str):
    if engine == "trino":
        return trino("iceberg", FED).cursor()
    cur = hs2(IMPALA_HOST if engine == "impala" else HIVE_HOST).cursor()
    if engine == "hive":
        cur.execute("SET hive.query.results.cache.enabled=false")
    return cur


def timed(cur, sql: str):
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    return rows, round(time.time() - t, 1)


def run(engine: str) -> list[dict]:
    cur, out = cursor(engine), []
    man, _ = timed(cur, Q["manifest"])
    latest = {}
    for m, n, ts in man:
        if m not in latest or ts > latest[m][1]:
            latest[m] = (n, ts)
    gen = {int(m.replace("-", "")): n for m, (n, _) in latest.items()}

    rows, s = timed(cur, Q["counts"])
    got = {int(r[0]): int(r[1]) for r in rows}
    bad = {k: (gen.get(k), got.get(k)) for k in set(gen) | set(got) if gen.get(k) != got.get(k)}
    out.append({"query": "counts", "seconds": s, "pass": not bad and len(got) == 36,
                "result": f"{len(got)} months, total {sum(got.values()):,}, mismatches {len(bad)}"})

    exp = expected_mix()
    drift = {"CASH_WITHDRAWAL": -1, "P2P_TRANSFER": +1}          # planted direction over the 36 months
    for name in ("shares_2024_01", "shares"):
        rows, s = timed(cur, Q[name])
        diff = {r[0]: round(float(r[1]) - exp.get(r[0], 0), 2) for r in rows}
        if name == "shares_2024_01":
            worst = max(diff.items(), key=lambda kv: abs(kv[1]))
            ok = abs(worst[1]) <= 2.0 and len(rows) == 16
            res = f"Jan-2024 (no drift): {len(rows)} categories, max |actual - Spend mix| = {abs(worst[1]):.2f} pt ({worst[0]})"
        else:
            rest = {k: v for k, v in diff.items() if k not in drift}
            worst = max(rest.items(), key=lambda kv: abs(kv[1]))
            ok = abs(worst[1]) <= 2.0 and all(diff[k] * d > 0 for k, d in drift.items())
            res = (f"36 months: 14 categories max {abs(worst[1]):.2f} pt ({worst[0]}); planted drift "
                   + ", ".join(f"{k} {diff[k]:+.2f} pt" for k in drift))
        out.append({"query": name, "seconds": s, "pass": ok, "result": res,
                    "detail": {r[0]: {"actual": round(float(r[1]), 2), "spend_mix": round(exp.get(r[0], 0), 2)}
                               for r in rows}})

    rows, s = timed(cur, Q["story1_upi_outage"])
    top = rows[0]
    out.append({"query": "story1_upi_outage", "seconds": s,
                "pass": top[0] == "Maharashtra" and int(top[1]) == 202508 and float(top[2]) > 6,
                "result": "; ".join(f"{r[0]} {r[1]} {float(r[2]):.2f}%" for r in rows)})

    rows, s = timed(cur, Q["story2_festive_travel"])
    by = {(r[0], int(r[1])): float(r[2]) for r in rows}
    south_fest = (by[("South", 10)] + by[("South", 11)]) / 2
    south_base = (by[("South", 8)] + by[("South", 9)]) / 2
    other_fest = sum(v for (z, mo), v in by.items() if z != "South" and mo in (10, 11)) / \
        max(1, sum(1 for (z, mo) in by if z != "South" and mo in (10, 11)))
    out.append({"query": "story2_festive_travel", "seconds": s, "pass": south_fest > 1.8 * south_base,
                "result": f"South TRAVEL Oct-Nov {south_fest:.2f}% vs Aug-Sep {south_base:.2f}%; "
                          f"other zones Oct-Nov {other_fest:.2f}%"})

    rows, s = timed(cur, Q["story3_atm_decline"])
    first, last = float(rows[0][1]), float(rows[-1][1])
    out.append({"query": "story3_atm_decline", "seconds": s, "pass": last < 0.6 * first,
                "result": f"ATM share {rows[0][0]} {first:.2f}% -> {rows[-1][0]} {last:.2f}% ({last / first:.0%})"})
    for r in out:
        r["engine"] = engine
        print(json.dumps({k: v for k, v in r.items() if k != "detail"}), flush=True)
    return out


def main() -> int:
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    res = []
    for e in (["impala", "trino", "hive"] if which == "all" else [which]):
        res += run(e)
    (HERE / "logs" / f"rfd2b_validate_{which}_{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(json.dumps(res, indent=1))
    return 0 if all(r["pass"] for r in res) else 1


if __name__ == "__main__":
    raise SystemExit(main())
