"""
Report sections for the tuning and caching sessions (used by build_report.py), plus the CSV/XLSX export.
Every number is read from the evidence files:
  evidence/rfd2b/before_*.json, after_*.json, grid_*.json   BEFORE / AFTER / grid cells (tune_rfd2b.py)
  evidence/rfd2b/tuning_*_cell_*.json                         the runs of each cell (cold = run 1)
  evidence/rfd2b/cache_hits_*.json                            data cache hit % of every BEFORE / AFTER run
  evidence/rfd2b/nocache_trino_cell_*.json                    Trino, caching session: D3, D4 and D3 on the lake
                                                              copy WITH the cache on (the cache-off change did not
                                                              reach the warehouse; hit 98.6-100%)
  federation/rfd/PARITY_AUDIT.md                              the resource and cache audit table
"""
from __future__ import annotations

import csv
import difflib
import json
import re
from pathlib import Path
from statistics import median

import matplotlib.pyplot as plt

from neutral import N

RFD = Path(__file__).resolve().parents[1]
ROOT = RFD.parents[1]
EV = RFD / "evidence" / "rfd2b"
ENG = (("hive", "Hive direct"), ("impala", "Impala direct"), ("trino", "Trino"))
BENCH_1212 = {("hive", "d3"): 74.6, ("hive", "d4"): 188.9, ("impala", "d3"): 16.3, ("impala", "d4"): 229.3,
              ("trino", "d3"): 8.9, ("trino", "d4"): 80.0}   # BENCHMARK.md 2026-12-12 medians (Impala tuple cache off)


def _ev(pat: str) -> Path:
    return sorted(EV.glob(pat))[-1]


def _j(p: Path):
    return json.loads(p.read_text())


def rel(p: Path) -> str:
    return str(p.relative_to(ROOT))


def data() -> dict:
    """Everything the sections and the export need, from the evidence files."""
    bf, af, gf, hf = _ev("before_*.json"), _ev("after_*.json"), _ev("grid_*.json"), _ev("cache_hits_*.json")
    tf = _ev("nocache_trino_cell_*.json")
    before, after, grid, hits, trino_cs = _j(bf)["cells"], _j(af)["cells"], _j(gf), _j(hf)["runs"], _j(tf)
    hit = {(r["set"], r["engine"], r["query"], r["run"]): r.get("hit_pct") for r in hits}
    rows = []
    for q in ("d3", "d4"):
        for e, label in ENG:
            cell_b = _j(EV / before[e]["file"])
            cell_a = _j(EV / after[e]["file"])
            rb = [r for r in cell_b["runs"] if r.get("query") == q and "wall_s" in r]
            ra = [r for r in cell_a["runs"] if r.get("query") == q and "wall_s" in r]
            warm_hits = [hit.get(("after", e, q, r["run"])) for r in ra[1:]]
            cold_hit = hit.get(("after", e, q, 1))
            if e == "hive" and cold_hit is None:
                cold_hit = 0.0   # the cold run reads the whole set from S3 (it is the reference of the derived %)
            # Trino BEFORE/AFTER have no cache metric; the caching-session runs of the same SQL and settings do
            tr = [r for r in trino_cs["runs"] if r.get("query") == q and "wall_s" in r] if e == "trino" else []
            if e == "trino":
                pct = lambda r: round(100 * r["cache_hit_bytes"] / (r["cache_hit_bytes"] + r["cache_miss_bytes"]), 1)  # noqa: E731
                cold_hit, warm_hits = pct(tr[0]), [pct(r) for r in tr[1:]]
            min_warm = min([h for h in warm_hits if h is not None], default=None)
            rows.append({
                "query": q.upper(), "engine": label, "engine_key": e,
                "bench_1212_s": BENCH_1212[(e, q)],
                "before_median_s": round(median(r["wall_s"] for r in rb), 2),
                "before_cold_s": rb[0]["wall_s"], "before_warm_median_s": round(median(r["wall_s"] for r in rb[1:]), 2),
                "after_median_s": round(median(r["wall_s"] for r in ra), 2),
                "after_cold_s": ra[0]["wall_s"], "after_warm_median_s": round(median(r["wall_s"] for r in ra[1:]), 2),
                "after_cold_hit_pct": cold_hit, "after_warm_hit_pct_min": min_warm,
                "hit_source": ("caching-session runs (same SQL and settings), not the AFTER runs" if e == "trino"
                               else "derived from S3 bytes read" if e == "hive" else "Impala profile DataCacheHitBytes"),
                "warm_cache_equal": None if min_warm is None else min_warm >= 90,
                "before_cpu_s": _med(rb, "cpu_s"), "after_cpu_s": _med(ra, "cpu_s"),
                "before_read_gb": _gb(_med(rb, "scanned_bytes")), "after_read_gb": _gb(_med(ra, "scanned_bytes")),
                "before_peak_gb": _gb(_med(rb, "peak_mem_bytes")), "after_peak_gb": _gb(_med(ra, "peak_mem_bytes")),
                "checksum_equal": _all_equal(rb + ra, q),
                "trino_cs_cold_s": tr[0]["wall_s"] if tr else None,
                "trino_cs_warm_median_s": round(median(r["wall_s"] for r in tr[1:]), 2) if tr else None,
                "files": f"{before[e]['file']}; {after[e]['file']}" + (f"; {tf.name}" if tr else ""),
            })
    lake = [r for r in trino_cs["runs"] if r.get("query") == "d3lake" and "wall_s" in r]
    live = [r for r in trino_cs["runs"] if r.get("query") == "d3" and "wall_s" in r]
    ocpu = [r["oracle_host_cpu"]["max_pct"] for r in live if r.get("oracle_host_cpu")]
    hp = lambda r: round(100 * r["cache_hit_bytes"] / (r["cache_hit_bytes"] + r["cache_miss_bytes"]), 1)  # noqa: E731
    lake_row = {"cold_s": lake[0]["wall_s"], "cold_hit_pct": hp(lake[0]), "warm_hit_pct_min": min(hp(r) for r in lake[1:]), "warm_median_s": round(median(r["wall_s"] for r in lake[1:]), 2),
                "live_cold_s": live[0]["wall_s"], "live_warm_median_s": round(median(r["wall_s"] for r in live[1:]), 2),
                "oracle_cpu_max_pct": max(ocpu) if ocpu else None,
                "checksum_equal": _all_equal(lake, "d3"), "file": tf.name}
    return {"rows": rows, "grid": grid, "lake": lake_row, "files": {"before": bf, "after": af, "grid": gf, "hits": hf, "trino": tf}}


def _med(runs, k):
    v = [r[k] for r in runs if r.get(k) is not None]
    return round(median(v), 2) if v else None


def _gb(b):
    return None if b is None else round(b / 1e9, 2)


def _all_equal(runs, q) -> bool:
    import sys
    sys.path[:0] = [str(RFD), str(RFD.parent)]
    from tune_rfd2b import reference, same
    ref = reference()
    return all(same(r["checksum"], ref[q]) for r in runs if "checksum" in r)


# ------------------------------------------------------------------ charts

def grouped_bars(cats, series: dict[str, list], title, path: Path, ylabel="median wall time (s)", log=False):
    fig, ax = plt.subplots(figsize=(7.2, 3.0), dpi=160)
    n = len(series)
    w = 0.8 / n
    colors = ["#9DB4CF", "#2F5D8A", "#C9772E", "#5E8C5A"]
    for i, (name, vals) in enumerate(series.items()):
        xs = [x + (i - (n - 1) / 2) * w for x in range(len(cats))]
        b = ax.bar(xs, vals, w, label=N(name), color=colors[i % len(colors)])
        for rect, v in zip(b, vals):
            ax.text(rect.get_x() + rect.get_width() / 2, rect.get_height(), f"{v:,.1f}", ha="center", va="bottom", fontsize=6.5)
    ax.set_xticks(range(len(cats)))
    ax.set_xticklabels([N(c) for c in cats], fontsize=8)
    ax.set_ylabel(ylabel, fontsize=8)
    if log:
        ax.set_yscale("log")
    ax.set_title(N(title), fontsize=9)
    ax.legend(fontsize=7)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(axis="y", labelsize=7.5)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def waterfall(steps: list[tuple[str, float]], title, path: Path):
    """steps: (label, wall s) from BEFORE to AFTER; bars show each step's change."""
    fig, ax = plt.subplots(figsize=(6.0, 2.6), dpi=160)
    prev = None
    for i, (lab, v) in enumerate(steps):
        if prev is None or i == len(steps) - 1:
            ax.bar(i, v, color="#2F5D8A")
        else:
            lo, hi = min(prev, v), max(prev, v)
            ax.bar(i, hi - lo, bottom=lo, color="#5E8C5A" if v < prev else "#C9772E")
        ax.text(i, v, f"{v:,.1f}", ha="center", va="bottom", fontsize=7)
        prev = v
    ax.set_xticks(range(len(steps)))
    ax.set_xticklabels([N(s[0]) for s in steps], fontsize=7)
    ax.set_ylabel("median wall time (s)", fontsize=8)
    ax.set_title(N(title), fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(axis="y", labelsize=7.5)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def _rng(vals, nd=0) -> str:
    """'a-b%' or a single value when both ends round to the same number."""
    lo, hi = f"{min(vals):.{nd}f}", f"{max(vals):.{nd}f}"
    return f"{lo}%" if lo == hi else f"{lo}-{hi}%"


def _fmt(v, nd=1):
    if v is None:
        return "n/a"
    if isinstance(v, bool):
        return "yes" if v else "no"
    return f"{v:,.{nd}f}"


def ratio(a, b):
    return a / b if a and b else None


# ------------------------------------------------------------------ the sections

def executive(R, D, d7_note: str):
    rows = D["rows"]
    get = lambda q, e, k: next(r[k] for r in rows if r["query"] == q and r["engine_key"] == e)  # noqa: E731
    R.p("In scope (agreed with the bank): UC1 sources (Hive/Iceberg, Oracle, MySQL); UC2 D3 federated query; UC3 D4-D6 "
        "(heavy query, direct vs federation benchmark, memory/CPU, per user); UC4 D7 REST API; UC6 RBAC, masking, row "
        "filter; UC7 BI on Cloudera Data Visualization. Out of scope: UC5, UC8, Azure, Tableau.", bold_prefix="Scope. ")
    R.p("Headline: every engine tuned, the data cache on (as configured), equal compute (2 workers / executors of "
        "r5d.4xlarge, 32 vCPU per engine), warm median of runs 2-3 and the cold first run. BEFORE (untuned, same day) is "
        "shown alongside.", bold_prefix="How to read the numbers. ")
    t = []
    for q in ("D3", "D4"):
        for e, label in ENG:
            t.append([q, label, _fmt(get(q, e, "after_warm_median_s")), _fmt(get(q, e, "after_cold_s")),
                      _fmt(get(q, e, "before_median_s"))])
    R.table(["Query", "Engine", "AFTER warm median s", "AFTER cold s", "BEFORE median s"], t,
            [rel(D["files"]["before"]), rel(D["files"]["after"])], "Tuned, data cache on, equal compute", widths=[1.6, 4.4, 3.6, 3.4, 4.0])
    rr = []
    for q in ("D3", "D4"):
        tw = get(q, "trino", "after_warm_median_s")
        for e, label in ENG[:2]:
            v = ratio(get(q, e, "after_warm_median_s"), tw)
            rr.append([q, f"Trino vs {label}", f"{v:.2f}x" if v else "n/a",
                       "Trino faster" if v and v > 1 else "Trino slower" if v else ""])
    R.table(["Query", "Comparison", "Factor (warm, tuned vs tuned)", "Reading"], rr, rel(D["files"]["after"]),
            "Federation ratios, tuned against tuned", widths=[1.6, 5.0, 5.0, 5.4])
    w = lambda q, e: get(q, e, "after_warm_median_s")  # noqa: E731
    R.p(f"Impala is faster than Trino on both queries once it is tuned (MT_DOP=16): {w('D3', 'trino') / w('D3', 'impala'):.1f}x "
        f"on D3 and {w('D4', 'trino') / w('D4', 'impala'):.1f}x on D4. Trino is faster than Hive: {w('D3', 'hive') / w('D3', 'trino'):.1f}x "
        f"on D3 and {w('D4', 'hive') / w('D4', 'trino'):.1f}x on D4. On D3, Hive and Impala read a lake copy of the Oracle "
        "customer table, while Trino reads Oracle live; Trino on the same lake copy runs D3 in "
        f"{D['lake']['warm_median_s']:.1f} s warm, level with Impala ({get('D3', 'impala', 'after_warm_median_s'):.1f} s). "
        "So the case for Trino is federation without a copy pipeline, one governance layer across the lake and the "
        "source systems, and speed against Hive, not raw speed against a tuned Impala.", bold_prefix="What this means. ")
    P = prod_data()
    if P:
        pg = lambda q, e: next(r for r in P["rows"] if r["query"] == q and r["engine_key"] == e)  # noqa: E731
        R.p(f"D4 ran in {pg('D4', 'trino')['warm_median_s']:.1f} s on Trino with 160 vCPU (10 workers) against "
            f"{pg('D4', 'impala')['warm_median_s']:.1f} s on Impala, whose query used one 32-vCPU executor group of its 10 "
            "executors. Not equal compute: Trino spreads one query over all workers, Impala uses the other groups for "
            "concurrent queries (section 4).", bold_prefix="Production size (2026-12-14, labelled). ")
    S = source_data()
    if S:
        o = S["decomposition"]["oracle_d3"]
        R.p("The Oracle and MySQL sources were deliberately kept small (Oracle Free, 2 CPU threads; one "
            f"{S['regions']['ec2']['instance-type']} host), as production sources sized for transactions are; for D3, Oracle's own "
            f"execution explained {o['source_share_of_scan_pct']:.0f}% of the live read and its CPU was not the limit (section 3)."
            + (lambda X: "" if not X else
               f" The Oracle connector reads a table as one split; splitting D3's Oracle read into parallel customer_id ranges in "
               f"the query cut the live-read cost from {X['single']['live_read_cost_s']:.2f} s to {X['best']['live_read_cost_s']:.2f} s "
               f"(D3 {X['single']['wall_median_s']:.2f} -> {X['best']['wall_median_s']:.2f} s; lake copy {X['lake']['wall_median_s']:.2f} s), with Oracle "
               f"near its 2-thread limit beyond N = 2 (section 3).")(parallel_data()),
            bold_prefix="Sources. ")
    R.p("Governance (UC6): passed. The analyst sees hashed email, the last 4 card digits, a year-only onboard date and "
        "US-resident customers only, on Oracle and on the lake copy, through Trino, Impala and Hive; the manager's results "
        "are unchanged. " + d7_note)
    hv = next(r for r in rows if r["query"] == "D4" and r["engine_key"] == "hive")
    R.p("Caveats. 10x is not reached tuned against tuned on any comparison (section 2). The data cache was on for every "
        f"engine; no engine could be measured with its cache off (section 3). Hive's warm D4 runs read as little as "
        f"{hv['after_warm_hit_pct_min']:.0f}% from cache, so that cell is not called cache-equal. Hive per-query memory is not measurable in LLAP mode.",
        bold_prefix="")
    R.p("The 32 vCPU Trino numbers above were measured on federal-trino-1 before the 2026-12-14 incident (an attempt to "
        "disable Trino's data cache put that warehouse in Error). Its replacement, federal-trino (10 workers), was verified "
        "(catalogs, governance) and measured at production size against Impala in section 4.", bold_prefix="Trino warehouse. ")


def before_after(R, D, TMP: Path):
    rows, grid = D["rows"], D["grid"]
    R.h(1, "2. Before and after tuning")
    R.p("Same day, same method: the warehouse suspended and started (caches emptied where the engine allows it), then "
        "3 runs per query; BEFORE = default SQL and settings, AFTER = tuned SQL and the settings kept. Equal compute: 32 "
        "worker vCPU per engine. Every run's result checksum equals the reference.")
    t = []
    for r in rows:
        t.append([r["query"], r["engine"], _fmt(r["before_median_s"]), _fmt(r["after_median_s"]),
                  f"{r['before_median_s'] / r['after_median_s']:.2f}x ({100 * (1 - r['after_median_s'] / r['before_median_s']):.0f}%)",
                  f"{_fmt(r['before_cpu_s'], 0)} / {_fmt(r['after_cpu_s'], 0)}",
                  f"{_fmt(r['before_read_gb'], 2)} / {_fmt(r['after_read_gb'], 2)}",
                  f"{_fmt(r['before_peak_gb'], 2)} / {_fmt(r['after_peak_gb'], 2)}" if r["engine_key"] != "hive" else "not measurable",
                  "yes" if r["checksum_equal"] else "NO"])
    R.table(["Query", "Engine", "BEFORE median s", "AFTER median s", "Gain", "CPU s B / A", "Read GB B / A",
             "Peak GB B / A", "Checksums equal"], t, [rel(D["files"]["before"]), rel(D["files"]["after"])],
            "BEFORE and AFTER, median of 3", font=7, widths=[1.1, 2.4, 1.6, 1.6, 2.0, 2.2, 2.2, 2.2, 1.7])
    cgb = lambda f: _gb(next(r for r in _j(EV / f)["runs"] if r.get("query") == "d3")["scanned_bytes"])  # noqa: E731
    R.p("Read GB is the median of the 3 runs. Hive's warm D3 runs read from its cache, so its median shows 0.00 GB; its cold "
        f"D3 run read {cgb(_j(D['files']['before'])['cells']['hive']['file']):.1f} GB (BEFORE) and "
        f"{cgb(_j(D['files']['after'])['cells']['hive']['file']):.1f} GB (AFTER).", size=8, italic=True)
    fr = []
    for q in ("D3", "D4"):
        g = {r["engine_key"]: r for r in rows if r["query"] == q}
        for e, label in ENG[:2]:
            b = ratio(g[e]["before_median_s"], g["trino"]["before_median_s"])
            a = ratio(g[e]["after_median_s"], g["trino"]["after_median_s"])
            fr.append([q, f"Trino vs {label}", f"{b:.2f}x", f"{a:.2f}x", "grew" if a > b else "shrank"])
    R.table(["Query", "Comparison", "BEFORE vs BEFORE", "AFTER vs AFTER", "Ratio"], fr, rel(D["files"]["after"]),
            "Federation ratios before and after tuning", widths=[1.6, 5.0, 3.4, 3.4, 3.6])
    hd3 = next(r for r in rows if r["query"] == "D3" and r["engine_key"] == "hive")
    id4 = next(r for r in rows if r["query"] == "D4" and r["engine_key"] == "impala")
    cold_gb = lambda f: _gb(next(r for r in _j(EV / f)["runs"] if r.get("query") == "d3")["scanned_bytes"])  # noqa: E731
    R.p("Every ratio shrank or held: the tuning helped the direct engines more. The anchored window gave Hive and Impala "
        f"the partition pruning they lacked (Hive D3 cold read {cold_gb(_j(D['files']['before'])['cells']['hive']['file']):.1f} -> "
        f"{cold_gb(_j(D['files']['after'])['cells']['hive']['file']):.1f} GB), and MT_DOP=16 gave Impala the multi-threaded "
        f"joins and aggregation Trino already had (Impala D4 {id4['before_median_s']:.1f} -> {id4['after_median_s']:.1f} s).")
    # grouped bars
    for q in ("D3", "D4"):
        g = [r for r in rows if r["query"] == q]
        png = TMP / f"ba_{q}.png"
        grouped_bars([r["engine"] for r in g], {"BEFORE": [r["before_median_s"] for r in g], "AFTER": [r["after_median_s"] for r in g]},
                     f"{q}: BEFORE vs AFTER, median wall time", png, log=(q == "D4"))
        R.image(png, 15, f"{q} before and after tuning.", f"{rel(D['files']['before'])}, {rel(D['files']['after'])}")
    # attribution
    R.h(2, "Attribution: which change gave which gain")
    gi = {(c["engine"], c["sql"], json.dumps({k: v for k, v in c["settings"].items()
                                              if k in ("MT_DOP", "join_distribution_type")}, sort_keys=True)): c for c in grid}
    at = []
    for q in ("d3", "d4"):
        for e, label in ENG:
            base = gi[(e, "default", "{}")]["queries"][q]["median_s"]
            sqlc = gi[(e, "tuned", "{}")]["queries"][q]["median_s"]
            steps = [("BEFORE", base), ("+ tuned SQL", sqlc)]
            if e == "impala":
                steps.append(("+ MT_DOP=16", gi[(e, "tuned", json.dumps({"MT_DOP": "16"}))]["queries"][q]["median_s"]))
            png = TMP / f"wf_{e}_{q}.png"
            waterfall(steps, f"{label} {q.upper()}: cumulative change", png)
            at.append((label, q, steps, png))
    t = []
    for label, q, steps, _ in at:
        for (l0, v0), (l1, v1) in zip(steps, steps[1:]):
            t.append([q.upper(), label, l1.lstrip("+ "), _fmt(v0), _fmt(v1), f"{v0 / v1:.2f}x"])
    R.table(["Query", "Engine", "Change (cumulative, in order applied)", "From s", "To s", "Gain"], t,
            rel(D["files"]["grid"]), "Cumulative attribution, grid cells (median of 3)", widths=[1.4, 3.0, 5.4, 2.2, 2.2, 2.8])
    for i in range(0, len(at), 2):
        for label, q, steps, png in at[i:i + 2]:
            R.image(png, 11.5, f"{label} {q.upper()}: BEFORE to AFTER.", rel(D["files"]["grid"]))
    R.table(["Change", "Engines", "Result", "Kept"], [
        ["D4 fact pre-aggregation before the joins", "tested on Trino", "single run 502.0 s against 83.0 s", "no (reverted)"],
        ["Trino task_concurrency=16", "Trino", "single run D4 84.4 s against 83.0 s", "no"],
        ["Trino join_distribution_type=BROADCAST", "Trino", "3-round cells: D3 7.3 against 6.6 s, D4 84.8 against 81.8 s", "no"],
        ["Hive tez.grouping.min-size=256 MB", "Hive", "single run D4 187.3 s against 192.0 s", "no"],
        ["Oracle covering index on the 4 projected columns", "Trino D3", "single run 5.0 s against 5.1 s; Oracle host CPU 7-17% of the 2-vCPU host", "no (dropped)"],
    ], "federation/rfd/TUNING.md (tuning_*_single_*.json, tuning_trino_cell_*.json)", "Changes that gave nothing, or were reverted",
        widths=[5.0, 2.4, 7.0, 2.6])
    R.h(2, "The exact change list")
    strip = lambda p: [ln for ln in (RFD / p).read_text().splitlines() if not ln.lstrip().startswith("--")]  # noqa: E731
    diff = list(difflib.unified_diff(strip("d3_federated.sql"), strip("d3_federated_tuned.sql"),
                                     "d3_federated.sql", "d3_federated_tuned.sql", lineterm="", n=1))
    R.p("D3 tuned SQL (lever 1), applied to every engine; the Hive and Impala variants are derived by the same rules as the "
        "original:", size=9)
    R.mono("\n".join(diff), size=6.5, max_lines=45)
    R.table(["Setting", "Engine", "BEFORE", "AFTER", "Where", "Revert"], [
        ["MT_DOP", "Impala", "0", "16", "query option (SET MT_DOP=16)", "SET MT_DOP=0"],
        ["ENABLE_TUPLE_CACHE", "Impala", "0 in every measured run", "0", "query option (benchmark rule)", "SET ENABLE_TUPLE_CACHE=1"],
        ["hive.query.results.cache.enabled", "Hive", "false in every run", "false", "session (benchmark rule)", "SET ...=true"],
        ["(none kept)", "Trino", "-", "-", "-", "-"],
    ], "federation/rfd/TUNING.md", "Settings", widths=[3.6, 1.6, 2.8, 1.4, 4.4, 3.2], font=7.5)
    R.h(2, "10x, against each baseline, as measured")
    g = lambda q, e, k: next(r[k] for r in rows if r["query"] == q and r["engine_key"] == e)  # noqa: E731
    tx = []
    for q in ("D3", "D4"):
        ta = g(q, "trino", "after_median_s")
        for lab, e, k in (("Hive AFTER", "hive", "after_median_s"), ("Impala BEFORE", "impala", "before_median_s"),
                          ("Impala AFTER", "impala", "after_median_s")):
            v = ratio(g(q, e, k), ta)
            tx.append([q, lab, f"{v:.2f}x", "yes" if v >= 10 else "no"])
    R.table(["Query", "Trino AFTER against", "Factor", "10x"], tx, rel(D["files"]["after"]), "10x statement (Trino tuned)",
            widths=[1.6, 6.0, 4.4, 5.0])
    hb = ratio(g("D3", "hive", "before_median_s"), g("D3", "trino", "after_median_s"))
    R.p(f"Tuned against tuned, no comparison reaches 10x. The materialized view (D4 in about 0.6 s) stays a separate, "
        f"labelled pre-aggregation result.", bold_prefix="")
    R.p(f"Footnote: tuned Trino D3 against untuned Hive D3 is {hb:.1f}x. It compares a tuned engine with an untuned one "
        "and is not a headline result.", size=8, italic=True)
    R.h(2, "Drift against the published 2026-12-12 numbers")
    dr = [[r["query"], r["engine"], _fmt(r["bench_1212_s"]), _fmt(r["before_median_s"]),
           f"{100 * (r['before_median_s'] / r['bench_1212_s'] - 1):+.1f}%"] for r in rows]
    R.table(["Query", "Engine", "2026-12-12 median s", "BEFORE (2026-12-14) median s", "Drift"], dr,
            ["federation/rfd/BENCHMARK.md", rel(D["files"]["before"])], "Re-measured BEFORE against the published baseline",
            widths=[1.6, 4.0, 3.6, 4.4, 3.4])
    R.p("All within 15% except Trino D3 (-15.7%), which is within that query's run-to-run range (7.8 s on the 2026-12-14 "
        "morning repeat). Same size, data, statistics and SQL.")


def caching(R, D, TMP: Path):
    rows = D["rows"]
    R.page_break()
    R.h(1, "3. Caching and resource parity")
    audit = (RFD / "PARITY_AUDIT.md").read_text()
    tbl = audit.split("## The engines as measured in BEFORE and AFTER", 1)[1].split("\n## ", 1)[0]
    lines = [ln for ln in tbl.splitlines() if ln.startswith("|") and not ln.startswith("|---")]
    hdr = [c.strip() for c in lines[0].strip("|").split("|")]
    body = [[re.sub(r"[*`]", "", c.strip()) for c in ln.strip("|").split("|")] for ln in lines[1:]]
    body = [[re.sub(r"Measured hits:[^(]*", impala_hits_text(D) + " ", c) for c in r] for r in body]
    R.table(hdr, body, "federation/rfd/PARITY_AUDIT.md (CDW describe-vw-config, engine settings, query profiles)",
            "Resource and cache parity audit (as in BEFORE and AFTER)", font=6.5, widths=[2.6, 4.8, 4.8, 4.8])
    R.p("All three engines ran with their data cache on in BEFORE and AFTER. The result and intermediate caches (Hive "
        "results cache, Impala tuple cache) were off in every measured run; Trino has no equivalent.", bold_prefix="Data cache. ")
    R.p("No engine was measured with its data cache off. Trino's file system cache can only be disabled through the CDW "
        "connector API; the attempt on 2026-12-14 left a catalog property that Trino rejects and put the Trino warehouse in "
        "Error (federation/rfd/TUNING.md). Trino is therefore reported as \"cold only (cache cannot be disabled in CDW)\". The "
        "Hive and Impala cache-off passes were dropped by decision. Cache sizes differ (Hive 200 GB per daemon, Trino 30% of "
        "the cache disk, Impala not exposed); the working set (at most about 15 GB for D4) fits every engine's cache, so "
        "size does not limit any run here.", bold_prefix="Cache off. ")
    t = []
    for r in rows:
        flag = "" if r["warm_cache_equal"] is None or r["warm_cache_equal"] else " (below 90%: not cache-equal)"
        t.append([r["query"], r["engine"], _fmt(r["before_median_s"]), _fmt(r["after_warm_median_s"]),
                  f"{_fmt(r['after_cold_s'])} ({_fmt(r['after_cold_hit_pct'], 0)}% hit)",
                  f"{_fmt(r['after_warm_hit_pct_min'], 0)}%{flag}", "yes" if r["checksum_equal"] else "NO"])
    t.append(["D3", "Trino on the lake copy", "-", _fmt(D["lake"]["warm_median_s"]), f"{_fmt(D['lake']['cold_s'])} ({_fmt(D['lake']['cold_hit_pct'], 0)}% hit)",
              f"{_fmt(D['lake']['warm_hit_pct_min'], 0)}%", "yes" if D["lake"]["checksum_equal"] else "NO"])
    R.table(["Query", "Engine", "BEFORE median s", "AFTER warm median s", "Cold s (cache hit)", "Warm hit (lowest)",
             "Checksums equal"], t, [rel(D["files"]["after"]), rel(D["files"]["hits"]), rel(D["files"]["trino"])],
            "Final numbers: tuned, cache on, cold and warm", font=7.5, widths=[1.2, 3.4, 2.2, 2.6, 3.0, 3.0, 1.6])
    tc = [r["after_cold_hit_pct"] for r in rows if r["engine_key"] == "trino"] + [D["lake"]["cold_hit_pct"]]
    ic = [r["after_cold_hit_pct"] for r in rows if r["engine_key"] == "impala"]
    R.p("Trino's cold run reads from its cache: its file system cache survives the warehouse suspend and start "
        f"({_rng(tc, 1)} hits on the first run), unlike Impala's ({_rng(ic, 1)} on the first AFTER "
        "run) and Hive's (the first run reads the "
        "whole set from S3). So Trino's cold times are not data-cold. Trino's hit % comes from the caching-session runs of "
        "the same SQL and settings; its BEFORE / AFTER runs did not record the metric. Hive's % is derived from S3 bytes "
        "read (its LLAP IO counters are zero for these Iceberg reads).", size=9)
    cats = [f"{r['query']} {r['engine'].split()[0]}" for r in rows]
    png = TMP / "cold_warm.png"
    grouped_bars(cats, {"AFTER cold": [r["after_cold_s"] for r in rows], "AFTER warm median": [r["after_warm_median_s"] for r in rows]},
                 "Tuned, cache on: cold first run vs warm median", png, log=True)
    R.image(png, 15.5, "Cold and warm, tuned, data cache on (log scale).", rel(D["files"]["after"]))
    R.h(2, "D3 decomposition: engine speed vs the live Oracle read")
    L = D["lake"]
    imp = next(r for r in rows if r["query"] == "D3" and r["engine_key"] == "impala")
    R.table(["D3 variant (tuned, cache on)", "Cold s", "Warm median s", "Reads"], [
        ["Trino, Oracle live (federated)", _fmt(L["live_cold_s"]), _fmt(L["live_warm_median_s"]), "Iceberg + Oracle (JDBC, 1 split)"],
        ["Trino, lake copy", _fmt(L["cold_s"]), _fmt(L["warm_median_s"]), "Iceberg only"],
        ["Impala, lake copy (AFTER)", _fmt(imp["after_cold_s"]), _fmt(imp["after_warm_median_s"]), "Iceberg only"],
    ], [L["file"], rel(D["files"]["after"])], "Engine speed against the cost of reading Oracle live", widths=[5.6, 2.2, 3.0, 6.2])
    R.p(f"Trino on the lake copy is level with tuned Impala; reading Oracle live adds about "
        f"{L['live_warm_median_s'] - L['warm_median_s']:.1f} s warm (2026-12-14, 32 vCPU). During these live runs the Oracle "
        f"host's CPU peaked at {L['oracle_cpu_max_pct']}% of the 2-vCPU host (about {2 * L['oracle_cpu_max_pct']}% of one core; "
        "vmstat); Oracle Free is limited to 2 CPU threads. Inferred: the hop is bound by Trino's single JDBC split rather than "
        "by Oracle (see Source systems as a constraint, below); splitting the read into parallel ranges confirms it "
        "(Parallel live reads from a constrained source, below).")
    source_constraint(R, D)
    parallel_reads(R)
    R.h(2, "Remaining asymmetries")
    R.bullets([
        "Cache hit ratios: Impala and Trino measured; Hive derived from S3 bytes read.",
        "Cache sizes differ and Impala's is not exposed; the working set fits all three.",
        "Trino's cache survives a restart, so its cold runs are not data-cold; Impala's and Hive's are.",
        f"Hive's warm D4 runs read as little as {next(r for r in rows if r['query'] == 'D4' and r['engine_key'] == 'hive')['after_warm_hit_pct_min']:.0f}% from cache: not cache-equal.",
        "Metadata: Impala and Hive keep table metadata in memory between queries; Trino reads the Hive Metastore each time.",
        "Threads: Impala MT_DOP=16 is capped at 12 cores per node by admission control; Hive has 12 executors per daemon.",
        "D3: Trino reads Oracle live; Hive and Impala read the lake copy.",
    ])


def export(D, outdir: Path) -> list[Path]:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    cols = ["query", "engine", "bench_1212_s", "before_median_s", "before_cold_s", "before_warm_median_s", "after_median_s",
            "after_cold_s", "after_warm_median_s", "after_cold_hit_pct", "after_warm_hit_pct_min", "warm_cache_equal",
            "hit_source", "before_cpu_s", "after_cpu_s", "before_read_gb", "after_read_gb", "before_peak_gb", "after_peak_gb",
            "checksum_equal", "files"]
    csvp = outdir / "RFD_Before_After_Tuning.csv"
    with csvp.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for r in D["rows"]:
            w.writerow({k: N(v) for k, v in r.items()})
        L = D["lake"]
        w.writerow({"query": "D3", "engine": "Trino on the lake copy", "after_cold_s": L["cold_s"],
                    "after_warm_median_s": L["warm_median_s"], "checksum_equal": L["checksum_equal"], "files": N(L["file"])})
    wb = Workbook()
    hfill = PatternFill("solid", fgColor="D9E2F3")
    first = True
    for q in ("D3", "D4"):
        ws = wb.active if first else wb.create_sheet()
        first = False
        ws.title = q
        ws.append(cols)
        for r in D["rows"]:
            if r["query"] == q:
                ws.append([N(r.get(c)) for c in cols])
        if q == "D3":
            L = D["lake"]
            ws.append(["D3", "Trino on the lake copy", None, None, None, None, None, L["cold_s"], L["warm_median_s"],
                       None, None, None, None, None, None, None, None, None, None, L["checksum_equal"], N(L["file"])])
    ws = wb.create_sheet("Changes")
    ws.append(["change", "engines", "kind", "before", "after", "where", "revert", "kept", "effect"])
    for row in (["anchored D3 window (d3_federated_tuned.sql)", "all", "SQL", "max(txn_date) at run time", "DATE '2026-12-31'",
                 "query text", "use d3_federated.sql", "yes", "Hive D3 3.4x, Impala D3 2.9x, Trino D3 1.14x"],
                ["MT_DOP", "Impala", "setting", "0", "16", "query option", "SET MT_DOP=0", "yes", "Impala D4 6.0x"],
                ["D4 pre-aggregation", "Trino (tested)", "SQL", "-", "-", "query text", "-", "no", "6x slower"],
                ["task_concurrency", "Trino", "setting", "8", "16", "session", "-", "no", "no gain"],
                ["join_distribution_type", "Trino", "setting", "AUTOMATIC", "BROADCAST", "session", "-", "no", "no gain"],
                ["tez.grouping.min-size", "Hive", "setting", "undefined", "268435456", "session", "-", "no", "no gain"],
                ["Oracle covering index", "Trino D3", "Oracle", "absent", "IX_CP_D3_COVER", "FED_DEMO", "DROP INDEX", "no", "no gain; dropped"]):
        ws.append(row)
    ws = wb.create_sheet("Parity audit")
    audit = (RFD / "PARITY_AUDIT.md").read_text()
    tbl = audit.split("## The engines as measured in BEFORE and AFTER", 1)[1].split("\n## ", 1)[0]
    for ln in tbl.splitlines():
        if ln.startswith("|") and not ln.startswith("|---"):
            ws.append([N(re.sub(r"Measured hits:[^(]*", impala_hits_text(D) + " ", re.sub(r"[*`]", "", c.strip())))
                       for c in ln.strip("|").split("|")])
    for s in wb.worksheets:
        for c in s[1]:
            c.font = Font(bold=True)
            c.fill = hfill
    xp = outdir / "RFD_Before_After_Tuning.xlsx"
    wb.save(xp)
    return [csvp, xp]


# ------------------------------------------------------------------ production size (federal-trino vs Impala)

def prod_data() -> dict | None:
    tf, imf = sorted(EV.glob("prodsize_trino_cell_*.json")), sorted(EV.glob("prodsize_impala_cell_*.json"))
    if not tf or not imf:
        return None
    t, i = _j(tf[-1]), _j(imf[-1])
    hp = lambda r: (round(100 * r["cache_hit_bytes"] / (r["cache_hit_bytes"] + r["cache_miss_bytes"]), 1)  # noqa: E731
                    if r.get("cache_hit_bytes") is not None else round(100 * r["cache_hit_ratio"], 1) if r.get("cache_hit_ratio") is not None else None)
    rows = []
    for eng, cell, label in (("trino", t, "Trino (federal-trino, 10 workers)"), ("impala", i, "Impala (federal-impala-1, 10 executors)")):
        for q in ("d3", "d4", "d3lake"):
            runs = [r for r in cell["runs"] if r.get("query") == q and "wall_s" in r]
            if not runs:
                continue
            rows.append({"query": {"d3": "D3", "d4": "D4", "d3lake": "D3 lake copy"}[q], "engine": label, "engine_key": eng,
                         "cold_s": runs[0]["wall_s"], "cold_hit_pct": hp(runs[0]),
                         "warm_median_s": round(median(r["wall_s"] for r in runs[1:]), 2),
                         "warm_hit_pct_min": min(h for h in (hp(r) for r in runs[1:]) if h is not None),
                         "cpu_s_median": round(median(r["cpu_s"] for r in runs), 1),
                         "checksum_equal": _all_equal(runs, "d3" if q != "d4" else "d4"),
                         "oracle_cpu_max_pct": max((r["oracle_host_cpu"]["max_pct"] for r in runs if r.get("oracle_host_cpu")), default=None),
                         "file": (tf if eng == "trino" else imf)[-1].name})
    return {"rows": rows, "files": [tf[-1], imf[-1]],
            "sizes": {"trino": t["sizes_before"].get("trino"), "impala": i["sizes_before"].get("impala")}}


def production(R, P, TMP: Path, D: dict | None = None):
    R.page_break()
    R.h(1, "4. Production size: Trino vs Impala at 10 executors")
    R.p("A separate, labelled result: not equal compute per query. Trino ran on federal-trino (10 workers, r5d.4xlarge, "
        "160 vCPU, 1 coordinator), the warehouse that replaced federal-trino-1 on 2026-12-14; Impala on federal-impala-1 "
        "at its current 10 executors (r5d.4xlarge). Tuned SQL; Impala MT_DOP=16 and tuple cache off; Trino on its default "
        "session properties (no Trino property was kept by the tuning, so none needed rescaling from 2 to 10 workers). "
        "Data cache on. 1 cold + 3 warm runs, warm median; no suspend / start (shared warehouse).", bold_prefix="What was measured. ")
    R.p("Impala admits each query to one executor group of 2 executors: its 10 executors are 5 groups, and every D3 / D4 "
        "here ran on 2 hosts (32 vCPU). Trino spreads one query over all 10 workers (160 vCPU). So this compares each "
        "engine as deployed at production size, not equal compute per query; Impala's other groups serve concurrent queries.",
        bold_prefix="Compute per query. ")
    vcpu = {"trino": 160, "impala": 32}
    t = [[r["query"], r["engine"], str(vcpu[r["engine_key"]]), f"{r['warm_median_s']:.1f}", f"{r['cold_s']:.1f} ({r['cold_hit_pct']:.0f}% hit)",
          f"{r['warm_hit_pct_min']:.0f}%" + (" (below 90%)" if r["warm_hit_pct_min"] < 90 else ""),
          f"{r['cpu_s_median']:,.0f}", "yes" if r["checksum_equal"] else "NO"] for r in P["rows"]]
    R.table(["Query", "Engine", "vCPU per query", "Warm median s", "Cold s (cache hit)", "Warm hit (lowest)", "CPU s (median)",
             "Checksums equal"], t, [rel(f) for f in P["files"]], "Production size, tuned, cache on", font=7.5,
            widths=[1.8, 4.2, 1.5, 1.7, 2.6, 2.4, 1.6, 1.2])
    g = lambda q, e: next((r for r in P["rows"] if r["query"] == q and r["engine_key"] == e), None)  # noqa: E731
    rr = []
    for q in ("D3", "D4"):
        a, b = g(q, "trino"), g(q, "impala")
        v = b["warm_median_s"] / a["warm_median_s"]
        rr.append([q, f"{a['warm_median_s']:.1f} s on 160 vCPU, {a['cpu_s_median']:,.0f} CPU s",
                   f"{b['warm_median_s']:.1f} s on 32 vCPU (one group), {b['cpu_s_median']:,.0f} CPU s", f"{v:.2f}"])
    R.table(["Query", "Trino (one query, all 10 workers)", "Impala (one query, one 2-executor group)",
             "Impala / Trino wall time"], rr, [rel(f) for f in P["files"]],
            "Wall time with the compute each query used", widths=[1.4, 5.6, 6.6, 3.4])
    a4, b4 = g("D4", "trino"), g("D4", "impala")
    msg = ("The two engines scale differently. Trino spreads one query over every worker: ")
    if D:
        t32 = next(r for r in D["rows"] if r["query"] == "D4" and r["engine_key"] == "trino")["after_warm_median_s"]
        msg += (f"its D4 went from {t32:.1f} s warm at 32 vCPU (AFTER) to {a4['warm_median_s']:.1f} s at 160 vCPU, "
                f"{t32 / a4['warm_median_s']:.1f}x faster for 5x the compute, using about the same CPU seconds. ")
    msg += ("Impala scales concurrency: its extra executors form more groups for more simultaneous queries, while one query "
            f"keeps one group (32 vCPU) and used {b4['cpu_s_median']:,.0f} CPU s for D4. So the D4 times above compare "
            "160 vCPU against 32 vCPU for a single query; they are not an equal-compute result (that is section 2).")
    R.p(msg, bold_prefix="Scaling behaviour. ")
    ib = [r["wall_s"] for r in _j(EV / b4["file"])["runs"] if r.get("query") == "d4" and "wall_s" in r][1:]
    lowhit = [f"{r['query']} {r['engine_key'].title()} ({r['warm_hit_pct_min']:.0f}%)" for r in P["rows"] if r["warm_hit_pct_min"] < 90]
    R.p(f"Impala's D4 warm runs ranged {min(ib):.1f}-{max(ib):.1f} s on the shared warehouse (the median is reported). "
        + (f"Warm cache hit below 90% (flagged, not cache-equal): {', '.join(lowhit)}." if lowhit else ""), size=9, italic=True)
    L, Lv = g("D3 lake copy", "trino"), g("D3", "trino")
    R.p(f"D3 split at production size (2026-12-14, 160 vCPU): Trino reading Oracle live {Lv['warm_median_s']:.1f} s warm, Trino on the lake copy "
        f"{L['warm_median_s']:.1f} s; the live Oracle read adds about {Lv['warm_median_s'] - L['warm_median_s']:.1f} s. The Oracle "
        f"host's CPU peaked at {Lv['oracle_cpu_max_pct']}% of the 2-vCPU host (about {2 * Lv['oracle_cpu_max_pct']}% of one core; vmstat) "
        "during these runs.", bold_prefix="")
    cats = [f"{r['query']} {r['engine_key'].title()}" for r in P["rows"]]
    png = TMP / "prodsize.png"
    grouped_bars(cats, {"cold": [r["cold_s"] for r in P["rows"]], "warm median": [r["warm_median_s"] for r in P["rows"]]},
                 "Production size: cold and warm (Trino 160 vCPU per query, Impala 32 vCPU per query)", png)
    R.image(png, 15.5, "Production size, tuned, cache on.", ", ".join(rel(f) for f in P["files"]))


def export_prod(P, xlsx: Path):
    from openpyxl import load_workbook
    from openpyxl.styles import Font, PatternFill
    wb = load_workbook(xlsx)
    ws = wb.create_sheet("Production size")
    cols = ["query", "engine", "warm_median_s", "cold_s", "cold_hit_pct", "warm_hit_pct_min", "cpu_s_median", "checksum_equal",
            "oracle_cpu_max_pct", "file"]
    ws.append(cols)
    for r in P["rows"]:
        ws.append([N(r.get(c)) for c in cols])
    ws.append([])
    ws.append(["note", "Impala runs a query on one executor group of 2 executors (32 vCPU); Trino on all 10 workers (160 vCPU)"])
    for c in ws[1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor="D9E2F3")
    wb.save(xlsx)


# ------------------------------------------------------------------ source systems as a constraint

def source_data() -> dict | None:
    f = sorted(EV.glob("source_diag_*.json"))
    if not f:
        return None
    d = _j(f[-1])
    if "decomposition" not in d:
        return None
    hm = [r["source_load"]["host_cpu_pct_max"] for r in d["runs"] if r["source_load"].get("host_cpu_pct_max") is not None]
    return d | {"file": f[-1], "host_max": max(hm) if hm else None}


def src_cpu(S) -> str:
    """Container and host CPU of the source-diagnosis run, each in % of one core and % of the 2-vCPU host."""
    def mx(prefix, name):
        v = [c["cpu_pct_max"] for r in S["runs"] if r["label"].startswith(prefix)
             for n, c in r["source_load"]["containers"].items() if name in n]
        return max(v) if v else None
    o, m, h = mx("D3", "oracle"), mx("UC2", "mysql"), S["host_max"]
    return (f"Oracle container at most {o:.0f}% of one core (about {o / 2:.0f}% of the 2-vCPU host; docker stats, during D3); "
            f"MySQL container at most {m:.0f}% of one core (about {m / 2:.0f}% of the host, during UC2); EC2 host at most {h}% of "
            f"the 2-vCPU host (about {2 * h}% of one core; vmstat).")


def impala_hits_text(D) -> str:
    """Impala's data-cache hits from the cache-hits evidence (replaces the audit table's rounded text)."""
    hits = _j(D["files"]["hits"])["runs"]
    imp = lambda st, cold: [r["hit_pct"] for r in hits if r["engine"] == "impala" and r["set"] == st  # noqa: E731
                            and (r["run"] == 1) == cold and r["hit_pct"] is not None]
    return (f"Measured hits: cold runs {_rng(imp('before', True), 1)} (BEFORE) and {_rng(imp('after', True), 1)} (AFTER), "
            f"warm runs {_rng(imp('before', False) + imp('after', False))} hit")


def source_constraint(R, D):
    S = source_data()
    if not S:
        return
    R.h(2, "Source systems as a constraint")
    ec = S["regions"]["ec2"]
    R.p(f"The Oracle and MySQL sources were deliberately kept on low resources: Oracle 26ai Free (limited to 2 CPU threads, "
        f"2 GB RAM and 12 GB of user data) and MySQL 8.4, both in containers on one EC2 {ec['instance-type']} instance "
        f"({ec['nproc']} vCPU, {ec['mem_gb']} GB visible), to reflect production source systems that are sized and protected for "
        "transactions, not analytics. Any federation engine is bounded by what the source can serve.")
    dc = S["decomposition"]
    rows = []
    for key, label in (("oracle_d3", "Oracle, D3 (customer_profile)"), ("oracle_uc2", "Oracle, UC2 (customer_profile_p1)"),
                       ("mysql_uc2", "MySQL, UC2 (crm_interactions)")):
        x = dc[key]
        rows.append([label, f"{x['source_rows_per_run']:,}", f"{x['trino_bytes'] / 1e6:,.1f}", str(x["splits"]),
                     f"{x['trino_scan_wall_s_mean']:.2f}", f"{x['source_exec_s_per_run']:.2f}",
                     "n/a" if x["source_cpu_s_per_run"] is None else f"{x['source_cpu_s_per_run']:.2f}",
                     "n/a" if x["fetch_round_trips_per_run"] is None else f"{x['fetch_round_trips_per_run']:.0f}",
                     f"{x['remainder_s']:.2f}", f"{x['source_share_of_scan_pct']:.0f}%"])
    R.table(["Live read (federal-trino)", "Rows", "MB", "Splits", "Trino scan s", "Source exec s", "Source CPU s", "Fetches",
             "Remainder s", "Source share"], rows, [rel(S["file"])],
            "Per live read, mean of 3 warm runs: Trino scan time against the source's own execution time", font=7,
            widths=[3.8, 1.5, 1.1, 1.0, 1.5, 1.5, 1.5, 1.2, 1.6, 1.4])
    L = D["lake"]
    P = prod_data()
    prod_txt = ""
    if P:
        g = lambda q: next(r for r in P["rows"] if r["query"] == q and r["engine_key"] == "trino")["warm_median_s"]  # noqa: E731
        prod_txt = f", about {g('D3') - g('D3 lake copy'):.1f} s at production size (2026-12-14, 160 vCPU)"
    lat = S["latency"]
    o = dc["oracle_d3"]
    R.bullets([
        f"Measured: for D3, Oracle executed the pushed query (only the 4 projected columns; D3 has no customer filter to push) in "
        f"{o['source_exec_s_per_run']:.2f} s per run ({o['source_cpu_s_per_run']:.2f} s CPU), {o['fetch_round_trips_per_run']:.0f} "
        f"fetches of about {o['rows_per_fetch']:,} rows; Trino's scan took {o['trino_scan_wall_s_mean']:.2f} s on one split, so the "
        f"source explains {o['source_share_of_scan_pct']:.0f}% of it.",
        f"Inferred, not measured: CDW and the EC2 instance are in the same region ({S['regions']['cdw_environment_region']}), where "
        f"network round trips are about 1 ms, so the {o['fetch_round_trips_per_run']:.0f} fetches account for roughly "
        f"{o['fetch_round_trips_per_run'] / 1000:.1f} s.",
        f"Inferred: the remaining {o['remainder_s']:.1f} s moves {o['trino_bytes'] / 1e6:.0f} MB (about "
        f"{o['trino_bytes'] / 1e6 / o['remainder_s']:.0f} MB/s, well below the network capacity), which is consistent with a "
        "single-connection serial read: Trino's Oracle connector reads the table as one split, so the source read does not "
        "parallelise across workers, and JDBC row decoding is serial.",
        f"Measured, not latency: trivial queries took {lat['oracle']['trino_elapsed_median_ms']:.0f} ms through the oracle catalog, "
        f"{lat['mysql']['trino_elapsed_median_ms']:.0f} ms through mysql and {lat['iceberg']['trino_elapsed_median_ms']:.0f} ms on "
        "iceberg (Trino elapsed, median of 10). That is Trino's end-to-end query overhead (planning, scheduling, coordinator), "
        "not network latency; the iceberg query being the slowest shows this.",
        "Measured, source-diagnosis run (2026-12-14, federal-trino, 160 vCPU): source CPU was not the bottleneck. " + src_cpu(S)
        + f" Oracle used {o['source_cpu_s_per_run']:.2f} s CPU per D3 execution (V$SQL). The EC2 host is a t3.large "
        f"(burstable); its CPU peaked at {S['host_max']}%, below its 30% baseline, so no CPU-credit throttling applied.",
        f"Scope: the effect shows in D3 (the live Oracle read adds about {L['live_warm_median_s'] - L['warm_median_s']:.1f} s on "
        f"2026-12-14 at 32 vCPU{prod_txt}; on the lake copy Trino matches Impala) and in any query that reads MySQL live. D4 reads only the lake and is not affected.",
        "Production recommendation, in order: push filters down to the source; parallel range reads where the source can take "
        "the load (next subsection); read from replicas; limit connections per source; materialise hot source tables into "
        "Iceberg for the largest reads (the lake copy removes the live read altogether). Keep the engines close to the sources "
        "(same region).",
    ])


# ------------------------------------------------------------------ parallel live reads from a constrained source

def parallel_data() -> dict | None:
    f = sorted(EV.glob("d3_parallel_oracle_2*.json"))
    if not f:
        return None
    d = _j(f[-1])
    sm = {(x["variant"], x["n"]): x for x in d["summary"]}
    proofs = {int(p.name.split("_N")[1].split("_")[0]): (p, _j(p)) for p in sorted(EV.glob("d3_parallel_oracle_prove_N*.json"))}
    par = [x for x in d["summary"] if isinstance(x["n"], int) and x["n"] > 1]
    return {"file": f[-1], "d": d, "single": sm[("D3 tuned, single Oracle read", 1)], "lake": sm[("D3 on the lake copy (floor)", "-")],
            "par": {x["n"]: x for x in par}, "best": min(par, key=lambda x: x["wall_median_s"]), "proofs": proofs}


def parallel_reads(R):
    X = parallel_data()
    if not X:
        return
    one, lake, par, best = X["single"], X["lake"], X["par"], X["best"]
    R.h(2, "Parallel live reads from a constrained source")
    R.p("The Trino Oracle connector has no read-parallelism setting: it reads a table as one JDBC split (the connector "
        "configuration holds only the connection; its session properties cover pushdown and writes). So the parallelism "
        "comes from the query: the Oracle side of tuned D3 becomes a UNION ALL of N branches, each reading one customer_id "
        "range (customer_id BETWEEN a AND b; the ids are contiguous, 1 to 2,000,000, so the ranges hold 2,000,000 / N rows "
        "each). Trino pushes each range down to Oracle and plans each branch as its own source fragment, so the N reads run "
        "on different workers at the same time. This is a Trino federation technique, measured against the same engine; "
        "it is not an engine comparison (Hive and Impala read the lake copy).", bold_prefix="Method. ")
    pf, pr = X["proofs"].get(4, next(iter(X["proofs"].values())))
    m = pr["manager"]
    v = m["oracle_vsql_delta"][0] if m["oracle_vsql_delta"] else {}
    ov = m["overlap"]
    rows = [[str(i + 1), f"{s_['pushed_range'][0]:,} - {s_['pushed_range'][1]:,}", f"{s_['rows']:,}", str(s_["splits"]), f"{s_['scan_wall_s']:.2f}"]
            for i, s_ in enumerate(m["oracle_scans"])]
    R.table(["Oracle scan", "Pushed range (customer_id)", "Rows", "Splits", "Scan s"], rows, pf.name,
            f"Proof, N = {pr['n']}: each Oracle scan carries its own range", widths=[2.2, 5.6, 3.0, 2.0, 2.2])
    R.bullets([
        f"Oracle V$SQL (delta over the run): one statement, {v.get('sql', '')[:0]}SELECT of the four D3 columns with a bound range "
        f"(CUSTOMER_ID >= :1 AND CUSTOMER_ID <= :2), {v.get('executions')} executions, {v.get('rows', 0):,} rows processed in all: no "
        "full-table read is repeated.",
        f"The {ov['scans_with_times']} scans overlap: together they spanned {ov['span_all_scans_s']:.1f} s against {ov['sum_of_scan_durations_s']:.1f} s of summed "
        "scan time (each scan's task start and end from Trino's query information).",
        f"Results: {m['rows']} rows, checksum equal to D3 ({'yes' if m['checksum_equal'] else 'NO'}); as the analyst, "
        f"{pr['analyst']['parallel_rows']} rows, equal to the analyst's single-read D3 ({'yes' if pr['analyst']['checksum_equal_to_single'] else 'NO'}): "
        "the Ranger row filter still applies to every branch. N = 2 and N = 8 passed the same checks.",
    ])
    t = []
    for x, lab in ((one, "Single Oracle read (tuned D3)"), *[(par[n], f"Parallel Oracle read, N = {n}") for n in sorted(par)], (lake, "Lake copy (floor)")):
        t.append([lab, f"{x['wall_median_s']:.2f}", f"{x['cold_s']:.2f}", "-" if x["live_read_cost_s"] is None else f"{x['live_read_cost_s']:.2f}",
                  f"{x['oracle_cpu_peak_pct_one_core']:.0f}% ({x['oracle_cpu_peak_pct_host']:.0f}% of host)", f"{x['host_cpu_peak_pct']}%",
                  "yes" if x["checksum_equal"] else "NO"])
    R.table(["D3 variant (trino-vw, 10 workers)", "Warm median s", "Cold s", "Live-read cost s", "Oracle CPU peak (one core; host)",
             "EC2 host CPU peak", "Checksum equal"], t, X["file"].name,
            f"D3 with the Oracle read split into N ranges ({X['d']['at'][:10]}; 1 cold + 3 warm, data cache on)", font=7.5,
            widths=[4.4, 1.6, 1.3, 1.6, 3.4, 1.8, 1.4])
    R.p(f"On the same engine, splitting the Oracle read cut D3 from {one['wall_median_s']:.2f} s to {best['wall_median_s']:.2f} s (best, N = {best['n']}) "
        f"against {lake['wall_median_s']:.2f} s on the lake copy: the live-read cost (minus the lake copy) fell from {one['live_read_cost_s']:.2f} s to "
        f"{best['live_read_cost_s']:.2f} s. Most of the gain comes at N = 2 ({par[2]['live_read_cost_s']:.2f} s); N = 4 and N = 8 add almost nothing.",
        bold_prefix="Result. ")
    R.p(f"The source pays for it. Oracle's CPU peaked at {one['oracle_cpu_peak_pct_one_core']:.0f}% of one core with one read, "
        f"{par[4]['oracle_cpu_peak_pct_one_core']:.0f}% at N = 4 ({par[4]['oracle_cpu_peak_pct_host']:.0f}% of the 2-vCPU host) and "
        f"{par[8]['oracle_cpu_peak_pct_one_core']:.0f}% at N = 8 ({par[8]['oracle_cpu_peak_pct_host']:.0f}%); the EC2 host reached {par[8]['host_cpu_peak_pct']}% at N = 8, "
        "where Oracle's statements queued (their summed elapsed time was well above their CPU time). Oracle Free runs at most "
        "2 CPU threads, which is where the gain flattens.", bold_prefix="Source load. ")
    R.p("Size N to the source's spare capacity, not to the warehouse. On production sources, run parallel reads off-peak or "
        "against a read replica.", bold_prefix="Recommendation. ")
    R.p("The technique applies to any JDBC source read as one split, MySQL included. It was not measured on MySQL because the "
        "PoC's MySQL reads are small (merchant_master 50,000 rows; crm_interactions 89,319 rows read in 0.21 s), where splitting "
        "gains nothing.", bold_prefix="Other sources. ")
