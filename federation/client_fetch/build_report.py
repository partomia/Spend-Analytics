#!/usr/bin/env python3
"""
Trino client fetch benchmark report: docs/reports/Trino_Client_Fetch_Benchmark.docx and .pdf, built from
federation/client_fetch/evidence (every number read from there) and run through the neutral names.
Reuses the table and text helpers of federation/rfd/report/build_report.py; does not touch that report.

  .venv/bin/python federation/client_fetch/build_report.py
"""
from __future__ import annotations

import json
import subprocess
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from docx.enum.text import WD_ALIGN_PARAGRAPH  # noqa: E402
from docx.shared import Pt, RGBColor  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "federation/rfd/report"))
import build_report as RB  # noqa: E402  (Report class, to_pdf, orphan_check)
from neutral import N  # noqa: E402

HERE = Path(__file__).resolve().parent
EV = HERE / "evidence"
OUT = ROOT / "docs/reports"
NAME = "Trino_Client_Fetch_Benchmark"


def j(p: Path):
    return json.loads(p.read_text())


def data():
    single = j(sorted(EV.glob("client_fetch_2*.json"))[-1])
    par_files = sorted(EV.glob("client_fetch_parallel_*.json"))
    par = {}
    for f in par_files:
        for s in j(f)["summary"]:
            par[s["n"]] = s | {"file": f.name}
    return single, par, par_files, j(EV / "table_bench_fetch_1m.json")


def chart(points, path: Path):
    ns = [p[0] for p in points]
    fig, ax = plt.subplots(figsize=(6.6, 2.9), dpi=160)
    ax.plot(ns, [p[1] for p in points], "-o", color="#2F5D8A", label="wall time (s)")
    ax.set_xlabel("parallel connections (N); N = 1 is one query", fontsize=8)
    ax.set_ylabel("wall time (s)", fontsize=8, color="#2F5D8A")
    ax.set_xticks(ns)
    ax.set_xlim(0, max(ns) + 2.5)
    for n, w in zip(ns, [p[1] for p in points]):
        ax.annotate(f"{w:.2f} s", (n, w), textcoords="offset points", xytext=(8, -10 if n == ns[0] else 2), ha="left", fontsize=7, color="#2F5D8A")
    ax2 = ax.twinx()
    ax2.plot(ns, [p[2] for p in points], "-s", color="#C9772E", label="MB/s (text width)")
    ax2.set_ylabel("MB/s (text width)", fontsize=8, color="#C9772E")
    for n, m in zip(ns, [p[2] for p in points]):
        ax2.annotate(f"{m:.0f} MB/s", (n, m), textcoords="offset points", xytext=(8, 4 if n == ns[0] else -9), ha="left", fontsize=7, color="#C9772E")
    ax.set_title("1,000,000 rows: wall time and MB/s against the number of connections", fontsize=9)
    ax.tick_params(labelsize=7.5)
    ax2.tick_params(labelsize=7.5)
    ax.spines[["top"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def build() -> Path:
    single, par, par_files, t = data()
    S = {s["setting"]: s for s in single["summary"]}
    env = single["environment"]
    d = S["default"]
    from statistics import median
    one_q = median(x["fetch_median_s"] for x in S.values())
    best = par[min(par, key=lambda n: par[n]["wall_median_s"])]
    r0 = next(r for r in single["runs"] if r.get("label") == "default" and r.get("run") == 2)["server"]
    out_mb = int(str(r0["output_bytes"]).rstrip("B")) / 1e6
    probe = next(r for r in single["runs"] if not r.get("timed", True))["driver_log_protocol"]
    R = RB.Report()
    R.doc.core_properties.author = "PoC team"
    R.doc.core_properties.last_modified_by = "PoC team"
    R.doc.core_properties.title = "Trino Client Fetch Benchmark"
    for _ in range(4):
        R.doc.add_paragraph()
    tp = R.doc.add_paragraph()
    tp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = tp.add_run("Trino Client Fetch Benchmark")
    r.bold = True
    r.font.size = Pt(22)
    r.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
    for line in ("1,000,000 rows over JDBC from a client in the same region: one query, and N parallel connections",
                 f"Measured {single['collected_at'][:10]} (UTC)", f"Report build {datetime.utcnow():%Y-%m-%d}"):
        p = R.doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.add_run(line).font.size = Pt(10.5)

    # ---------- 1 summary
    R.h(1, "1. Summary")
    R.bullets([
        f"One query on the direct protocol fetched 1,000,000 rows in about {one_q:.1f} s (median of the four single-query "
        f"settings, {min(x['fetch_median_s'] for x in S.values()):.2f}-{max(x['fetch_median_s'] for x in S.values()):.2f} s; about "
        f"{t['total_text_mb'] / one_q:.0f} MB/s, {t['rows'] / one_q:,.0f} rows/s). The result is one sequential stream through the coordinator; "
        f"neither the server (Trino used {r0['server_cpu_s']:.2f} CPU s) nor the client (about {d['client_cpu_pct_one_core_median']:.0f}% of one core) "
        "is CPU-bound. Fetch size and the client's spooling option had no effect.",
        f"Split over N parallel connections (N queries on disjoint slices of the table, not one query), the best result was "
        f"N = {best['n']}: {best['wall_median_s']:.2f} s for the 1,000,000 rows, {best['rows_per_s']:,} rows/s, {best['mb_per_s_text']:.0f} MB/s. "
        f"N = {max(par)} was slower than N = {best['n']}.",
        "Spooling (Trino's server-side protocol that transfers a single query's result in parallel segments) is not "
        "configured on this warehouse. It needs a spooling-manager configuration that the warehouse does not expose, so "
        "it is a Cloudera platform item.",
    ])
    R.p("This measures the driver and the transfer of a result to a client, not query compute: the query is a plain "
        "SELECT * of a fixed table.", italic=True, size=9)

    # ---------- 2 method and environment
    R.h(1, "2. Method and environment")
    cols = Counter(ty.split("(")[0] if not ty.startswith("timestamp") else ty for _, ty in t["columns"])
    R.bullets([
        f"Test table: {t['rows']:,} rows, {len(t['columns'])} columns ("
        + ", ".join(f"{n} {ty}" for ty, n in cols.items()) + f"), created once from a transactions table (one day of data, LIMIT "
        f"1,000,000); {t['iceberg_files']} Iceberg files, {t['iceberg_file_mb']:.0f} MB stored.",
        f"Row width (the MB/s basis): {t['avg_text_bytes_per_row']:.0f} bytes per row as text (each value's text length plus one "
        f"separator per column), {t['total_text_mb']:.0f} MB for the 1,000,000 rows.¹",
        "Query: SELECT * of the table. Every run must return exactly 1,000,000 rows and the same checksum, the sum of one "
        f"numeric column ({t['checksum_sum_amount_inr']}); every run did.",
        "Harness: a small Java program; per row it only counts and adds the checksum column. Fetch = execute to the last "
        "row; cold start = open the connection to the first row, in the JVM's first run. 1 cold + 5 warm runs per setting; "
        "the warm median is reported with the min-max.",
        "N parallel connections: the table split on mod(key, N) = i, one connection and one query per slice, all "
        "connections opened first and the slices started together; wall time until the last slice's last row.",
        "Server side: the query's elapsed, queued, planning and execution time from Trino's query information; the "
        "coordinator's CPU from its status endpoint, sampled every 0.5 s during the parallel runs.",
    ])
    R.table(["Component", "Detail"], [
        ["Trino", "Trino 481 (Cloudera build 0.481.1.2026.0.24.0-37), warehouse trino-vw"],
        ["Workers", "10 x r5d.4xlarge (16 vCPU each, 160 worker vCPU); 1 coordinator (16 processors), does not run tasks"],
        ["Result protocol", "direct (results through the coordinator); spooling not configured on the server"],
        ["Client host", f"CAI job in the same environment and region; request 4 vCPU / 16 GB ({env['runtime'].strip()} runtime)"],
        ["Java", f"{env['java']} (the runtime's own JRE)"],
        ["Driver", "Simba Trino JDBC 2.1.8.1007 (com.simba.trino.jdbc42.Driver), the Cloudera-shipped driver"],
        ["Connection", "LDAP authentication over TLS (port 443), the JRE's trust store; credentials as connection properties"],
        ["Changes", "none to the warehouse, connectors or catalogs; no session property set"],
    ], "client_fetch evidence (environment)", "Environment", widths=[3.2, 13.8])
    R.p(f"¹ Trino reports its own output size for the query as {out_mb:.0f} MB; on that basis the single-query rate is about "
        f"{out_mb / d['fetch_median_s']:.0f} MB/s and the N = {best['n']} rate about {out_mb / best['wall_median_s']:.0f} MB/s.", size=8, italic=True)

    # ---------- 3 results
    R.h(1, "3. Results")
    R.h(2, "One query (one connection)")
    lab = {"default": "default (EnableSpooling=0, fetch size not set)", "fetchsize_10000": "setFetchSize(10000)",
           "fetchsize_100000": "setFetchSize(100000)", "spooling_on": "EnableSpooling=1"}
    rows = [[lab[k], S[k]["protocol_used"], f"{S[k]['cold_start_s']:.2f}",
             f"{S[k]['fetch_median_s']:.2f} ({S[k]['fetch_min_s']:.2f}-{S[k]['fetch_max_s']:.2f})", f"{S[k]['rows_per_s']:,}",
             f"{S[k]['mb_per_s_text']:.1f}", f"{S[k]['server_elapsed_median_s']:.2f}", f"{S[k]['client_cpu_pct_one_core_median']:.0f}%"]
            for k in ("default", "fetchsize_10000", "fetchsize_100000", "spooling_on")]
    R.table(["Setting", "Protocol used", "Cold start s", "Fetch median s (min-max)", "Rows/s", "MB/s", "Trino server time s",
             "Client CPU (one core)"], rows, single and f"client_fetch_{single['run_id']}.json",
            "1,000,000 rows, 14 columns, one connection, Simba driver", font=7.5, widths=[4.0, 1.6, 1.5, 2.6, 1.6, 1.2, 1.8, 2.0])
    R.bullets([
        "Fetch size: the driver documents no fetch-size or page-size property. Statement.setFetchSize is accepted (the "
        "driver reports the value back) but has no measurable effect: all medians are within the run-to-run range.",
        "EnableSpooling=1: the driver advertised the spooling encodings (json+zstd, json+lz4, json), the server answered "
        f"with inline rows, and the driver fell back to the direct protocol without an error (its debug log, "
        f"{probe['log_bytes'] / 1e6:.0f} MB, shows no result segments). So this row is the direct protocol, not a spooling result.",
        f"Trino server time is the query's elapsed time: queued under 1 ms, planning a few ms, execution about "
        f"{r0['execution_s']:.0f} s with {r0['server_cpu_s']:.2f} CPU s. The execution time is the time the rows take to stream out.",
    ])
    R.h(2, "N parallel connections (N queries on disjoint slices, not one query)")
    rows = [["1 (one query)", "1,000,000", f"{d['cold_full_fetch_s']:.2f}", f"{d['fetch_median_s']:.2f} ({d['fetch_min_s']:.2f}-{d['fetch_max_s']:.2f})",
             f"{d['rows_per_s']:,}", f"{d['mb_per_s_text']:.1f}", f"{d['mb_per_s_text']:.1f}", f"{d['client_cpu_pct_one_core_median']:.0f}%", "not sampled"]]
    for n in sorted(par):
        s = par[n]
        rows.append([str(n), f"{s['rows']:,}", f"{s['cold_wall_s']:.2f}", f"{s['wall_median_s']:.2f} ({s['wall_min_s']:.2f}-{s['wall_max_s']:.2f})",
                     f"{s['rows_per_s']:,}", f"{s['mb_per_s_text']:.1f}", f"{s['per_stream_mb_per_s_median']:.1f}",
                     f"{s['client_cpu_pct_one_core_median']:.0f}%", f"{s['coordinator_process_cpu_avg_pct']:.0f}% avg, {s['coordinator_process_cpu_max_pct']:.0f}% peak"])
    R.table(["Connections (N)", "Rows (total)", "Cold wall s", "Wall median s (min-max)", "Rows/s", "MB/s", "Per-stream MB/s",
             "Client CPU (one core)", "Coordinator CPU (of 16)"], rows,
            [f"client_fetch_{single['run_id']}.json"] + [f.name for f in par_files], "Wall time until the last slice finishes", font=7.5,
            widths=[1.9, 1.7, 1.4, 2.6, 1.6, 1.2, 1.6, 1.9, 2.6])
    png = RB.TMP / "cfb_n.png"
    pts = [(1, d["fetch_median_s"], d["mb_per_s_text"])] + [(n, par[n]["wall_median_s"], par[n]["mb_per_s_text"]) for n in sorted(par)]
    chart(pts, png)
    R.image(png, 15, "Wall time and MB/s against N (warm medians; N = 1 is one query).", ", ".join([f"client_fetch_{single['run_id']}.json"] + [f.name for f in par_files]))
    s16 = par[max(par)]
    R.bullets([
        f"Throughput rose with N while each stream slowed (per-stream MB/s), up to N = {best['n']}. At N = {max(par)} the wall time "
        f"was longer than at N = {best['n']} and the client used {s16['client_cpu_pct_one_core_median']:.0f}% of one core, more than its "
        "4-vCPU request (inferred: the client host becomes the limit). No larger N was run.",
        "The coordinator's CPU grows with N: on the direct protocol every result row passes through it.",
    ])

    # ---------- 4 practical note
    R.h(1, "4. Practical note")
    R.p("Tools that read in parallel already get the N-connection throughput today, without any server change: for "
        "example Spark JDBC partitioned reads (a partition column with lower and upper bounds and a number of partitions) "
        "or extract jobs that split a table into ranges and fetch them concurrently. A single query on one connection is "
        "limited to the one-stream rate above until the server offers spooling.")

    # ---------- 5 snowflake
    R.h(1, "5. Snowflake's published figure")
    R.table(["Source", "Rows", "Fetch s", "Rows/s", "Conditions"], [
        ["Snowflake graphic (Universal Core driver benchmarks; shared as a screenshot, no link)", "1,000,000", "0.96-1.12",
         "about 0.9-1.0 million", "row width, columns, warehouse size, result format and result cache not stated"],
    ], "Snowflake graphic: '1 million rows. About 1 second. JDBC fetch time: 0.96-1.12 seconds'", "Published figure",
        font=7.5, widths=[5.0, 1.7, 1.6, 2.4, 6.3])
    R.p("No parity claim: the published figure states none of the conditions above, so it is listed for reference only.",
        size=9, italic=True)

    # ---------- 6 caveats
    R.h(1, "6. Caveats")
    R.bullets([
        "N parallel connections is N queries on disjoint slices, not one query; the client splits the table on a key it knows.",
        "Direct protocol only: spooling is not configured on this warehouse, so its effect is not measured.",
        "One client host (a CAI job, 4 vCPU requested), one table shape, one time of day, 5 warm runs per setting.",
        f"MB/s uses the text width of a row ({t['avg_text_bytes_per_row']:.0f} bytes); Trino's own output size is larger (footnote 1).",
    ])
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{NAME}.docx"
    R.doc.save(path)
    RB.LAST_TABLES = [(n, N(c) if c else c, [N(x) for x in first]) for n, c, first in R.tables]
    return path


def main() -> int:
    docx = build()
    pdf = RB.to_pdf(docx)
    bad = RB.orphan_check(pdf, RB.LAST_TABLES)
    pages = subprocess.run(["pdfinfo", str(pdf)], capture_output=True, text=True).stdout
    print(f"wrote {docx.relative_to(ROOT)} and {pdf.relative_to(ROOT)};",
          [ln for ln in pages.splitlines() if ln.startswith("Pages")][0], "| table header check:", bad or "ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
