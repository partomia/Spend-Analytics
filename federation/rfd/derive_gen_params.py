#!/usr/bin/env python3
"""
Derive the txn_fact generator's parameters from the existing Spend data (RFD_2B_SESSION step 1).

Reads the Spend silver/ref tables ONCE, aggregated only (no row-level data leaves Impala), and
writes cde/jobs/fed/gen_params.json, which the CDE generator ships as a resource. Read-only on
Spend: SELECTs only.

  .venv/bin/python federation/rfd/derive_gen_params.py

Mappings from Spend to the RFD model (documented in DATA_STORIES.md):
- channel ATM_CASH -> ATM (category CASH_WITHDRAWAL); UPI_P2P -> category P2P_TRANSFER (no merchant);
- segment SME_OWNER -> SME; MASS aged 56+ -> SENIOR; MASS with MID/HIGH/VERY_HIGH income -> SALARIED;
- 8 cities added (Spend has no North-East city and one Central city) so all six zones exist.
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")
from phase1_spend import ZONES  # noqa: E402
from run_uc2_uc3 import IMPALA_HOST, hs2  # noqa: E402

OUT = ROOT / "cde" / "jobs" / "fed" / "gen_params.json"
SE, CU = "rsingh_spend_anl_silver.spend_event", "rsingh_spend_anl_silver.customer"
MCM, GEO = "rsingh_spend_anl_ref.merchant_category_map", "rsingh_spend_anl_ref.pincode_geo"

SEG = """CASE WHEN c.segment = 'SME_OWNER' THEN 'SME'
     WHEN c.segment = 'MASS' AND c.age_band IN ('56-65', '66+') THEN 'SENIOR'
     WHEN c.segment = 'MASS' AND c.income_band IN ('MID', 'HIGH', 'VERY_HIGH') THEN 'SALARIED'
     ELSE c.segment END"""
CAT = """CASE WHEN e.channel = 'ATM_CASH' THEN 'CASH_WITHDRAWAL'
     WHEN e.channel = 'UPI_P2P' THEN 'P2P_TRANSFER'
     ELSE COALESCE(m.category, 'OTHER') END"""
CHAN = "CASE WHEN e.channel = 'ATM_CASH' THEN 'ATM' ELSE e.channel END"
BASE = f"FROM {SE} e JOIN {CU} c ON e.cif = c.cif LEFT JOIN {MCM} m ON e.merchant_key = m.merchant_key"

# Added cities (not in Spend's pincode_geo): real coordinates; tier by city size.
EXTRA_CITIES = [
    ("Assam", "Guwahati", 2, 26.14, 91.74), ("Meghalaya", "Shillong", 3, 25.58, 91.89),
    ("Tripura", "Agartala", 3, 23.83, 91.29), ("Manipur", "Imphal", 3, 24.82, 93.94),
    ("Madhya Pradesh", "Bhopal", 2, 23.26, 77.41), ("Chhattisgarh", "Raipur", 2, 21.25, 81.63),
    ("Bihar", "Patna", 2, 25.59, 85.14), ("Jharkhand", "Ranchi", 2, 23.34, 85.31),
]
ZONE_OF = {s: z for z, states in ZONES.items() for s in states}


def rows(cur, sql: str) -> list[tuple]:
    cur.execute(sql)
    return cur.fetchall()


def norm(d: dict) -> dict:
    t = sum(d.values())
    return {k: round(v / t, 6) for k, v in d.items()}


def main() -> int:
    cur = hs2(IMPALA_HOST).cursor()
    p: dict = {"source": "Spend silver/ref, aggregated (derive_gen_params.py)"}

    # Customers: segment mix, and age/income bands per segment.
    seg_rows = rows(cur, f"SELECT {SEG} AS seg, c.age_band, c.income_band, count(*) FROM {CU} c GROUP BY 1, 2, 3")
    seg, age, inc = {}, {}, {}
    for s, a, i, n in seg_rows:
        seg[s] = seg.get(s, 0) + n
        age.setdefault(s, {})[a] = age.setdefault(s, {}).get(a, 0) + n
        inc.setdefault(s, {})[i] = inc.setdefault(s, {}).get(i, 0) + n
    p["segment_mix"] = norm(seg)
    p["age_band_by_segment"] = {s: norm(v) for s, v in age.items()}
    p["income_band_by_segment"] = {s: norm(v) for s, v in inc.items()}

    # Cities: weight = Spend customers' home city share; added cities get their tier's mean weight x 0.5.
    home = {(r[0], r[1]): r[2] for r in rows(cur, f"SELECT home_state, home_city, count(*) FROM {CU} GROUP BY 1, 2")}
    geo = rows(cur, f"SELECT state, city, min(city_tier), avg(lat), avg(lon) FROM {GEO} GROUP BY 1, 2")
    cities = [dict(state=s, city=c, tier=int(t), lat=round(la, 4), lon=round(lo, 4), weight=home.get((s, c), 0),
                   source="spend") for s, c, t, la, lo in geo]
    tier_mean = {}
    for t in {c["tier"] for c in cities}:
        w = [c["weight"] for c in cities if c["tier"] == t and c["weight"]]
        tier_mean[t] = sum(w) / len(w) if w else 1
    for s, c, t, la, lo in EXTRA_CITIES:
        cities.append(dict(state=s, city=c, tier=t, lat=la, lon=lo, weight=round(tier_mean.get(t, 1) * 0.5),
                           source="added"))
    tot = sum(c["weight"] for c in cities)
    for c in cities:
        c["zone"] = ZONE_OF[c["state"]]
        c["weight"] = round(c["weight"] / tot, 6)
    p["cities"] = sorted(cities, key=lambda c: (c["zone"], c["state"], c["city"]))

    # Category mix (transaction count share) by city tier x segment.
    mix: dict = {}
    for t, s, cat, n in rows(cur, f"SELECT c.city_tier, {SEG}, {CAT}, count(*) {BASE} GROUP BY 1, 2, 3"):
        mix.setdefault(str(t), {}).setdefault(s, {})[cat] = n
    p["category_mix"] = {t: {s: norm(v) for s, v in d.items()} for t, d in mix.items()}

    # Amount per category: log-normal (mean and sigma of ln(amount)); segment multiplier on the median.
    p["amount_lognormal"] = {
        cat: {"mu": round(mu, 4), "sigma": round(sd, 4), "n": n}
        for cat, mu, sd, n in rows(cur, f"SELECT {CAT}, avg(ln(e.amount)), stddev(ln(e.amount)), count(*) {BASE} "
                                        "WHERE e.amount > 0 GROUP BY 1")}
    segmu = dict(rows(cur, f"SELECT {SEG}, avg(ln(e.amount)) {BASE} WHERE e.amount > 0 GROUP BY 1"))
    allmu = sum(segmu.values()) / len(segmu)
    p["segment_amount_factor"] = {s: round(math.exp(v - allmu), 4) for s, v in segmu.items()}

    # Channel mix per category; credit-card share of card spend per segment.
    ch: dict = {}
    for cat, c, n in rows(cur, f"SELECT {CAT}, {CHAN}, count(*) {BASE} GROUP BY 1, 2"):
        ch.setdefault(cat, {})[c] = n
    p["channel_by_category"] = {k: norm(v) for k, v in ch.items()}
    p["credit_share_by_segment"] = {
        s: round(cr / max(tot_, 1), 4) for s, cr, tot_ in rows(
            cur, f"SELECT {SEG}, sum(CASE WHEN e.card_type = 'CREDIT' THEN 1 ELSE 0 END), count(*) {BASE} "
                 "WHERE e.channel IN ('CARD_POS', 'CARD_ECOM') GROUP BY 1")}

    # MCC per category (merchant categories only).
    mcc: dict = {}
    for cat, m, n in rows(cur, f"SELECT {CAT}, e.mcc, count(*) {BASE} WHERE e.mcc IS NOT NULL GROUP BY 1, 2"):
        mcc.setdefault(cat, {})[str(m)] = n
    p["mcc_by_category"] = {k: norm(v) for k, v in mcc.items()}
    # Reference MCC codes per category (Spend's mcc_category): the merchant_dim draws its MCC from these.
    ref: dict = {}
    for m, cat in rows(cur, "SELECT mcc, category FROM rsingh_spend_anl_ref.mcc_category"):
        ref.setdefault(cat, []).append(int(m))
    p["mcc_ref"] = {k: sorted(v) for k, v in ref.items()}

    # Time profiles: hour of day, day of week (1 = Sunday, Impala dayofweek), calendar month, day of month.
    p["hour_profile"] = norm({str(h): n for h, n in rows(cur, f"SELECT hour(txn_ts), count(*) FROM {SE} GROUP BY 1")})
    p["dow_profile"] = norm({str(d): n for d, n in rows(cur, f"SELECT dayofweek(txn_date), count(*) FROM {SE} GROUP BY 1")})
    # Month: mean daily count per calendar month (Spend covers Apr-2025..Dec-2026, so months differ in coverage).
    mon = rows(cur, f"SELECT month(txn_date), count(*) / count(DISTINCT txn_date) FROM {SE} GROUP BY 1")
    m_mean = sum(v for _, v in mon) / len(mon)
    p["month_factor"] = {str(m): round(v / m_mean, 4) for m, v in mon}
    dom = rows(cur, f"SELECT day(txn_date), sum(amount) / count(DISTINCT trunc(txn_date, 'MM')) FROM {SE} GROUP BY 1")
    d_mean = sum(v for _, v in dom) / len(dom)
    p["day_of_month_amount_factor"] = {str(d): round(v / d_mean, 4) for d, v in dom}

    # Customer activity skew: sigma of ln(transactions per customer).
    (sig, mean_n), = rows(cur, f"SELECT stddev(ln(n)), avg(n) FROM (SELECT cif, count(*) n FROM {SE} GROUP BY 1) t")
    p["customer_activity_lognormal_sigma"] = round(sig, 4)
    p["spend_txn_per_customer_mean"] = round(mean_n, 1)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(p, indent=1, sort_keys=True) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {len(p['cities'])} cities, {len(p['amount_lognormal'])} categories, "
          f"segments {sorted(p['segment_mix'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
