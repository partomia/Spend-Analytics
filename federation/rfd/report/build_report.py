#!/usr/bin/env python3
"""
Part B: the RFD PoC benchmark and evidence report, built from the evidence files so it regenerates
exactly. Every number in a table or a chart is read from an evidence file (named in the table's
footnote); nothing is typed by hand.

  .venv/bin/python federation/rfd/report/build_report.py            # DOCX + PDF (LibreOffice headless)
  .venv/bin/python federation/rfd/report/build_report.py --no-pdf

Outputs: docs/reports/RFD_Federation_Benchmark_Report.docx and .pdf. The PDF is built twice: the
first pass finds the page of each heading, the second writes those page numbers into the contents.
Needs python-docx and matplotlib (federation/rfd/report/requirements.txt) and soffice for the PDF.
"""
from __future__ import annotations

import argparse
import glob
import json
import math
import re
import subprocess
import tempfile
from datetime import datetime
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from docx import Document  # noqa: E402
from docx.enum.section import WD_ORIENT  # noqa: E402,F401
from docx.enum.table import WD_TABLE_ALIGNMENT  # noqa: E402
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK  # noqa: E402
from docx.oxml import OxmlElement  # noqa: E402
from docx.oxml.ns import qn  # noqa: E402
from docx.shared import Cm, Pt, RGBColor  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
RFD = ROOT / "federation/rfd"
EV = RFD / "evidence/rfd2b"
OUT = ROOT / "docs/reports"
NAME = "RFD_Federation_Benchmark_Report"
TMP = Path(tempfile.mkdtemp(prefix="rfd_report_"))

ENGINES = [  # bench key -> label (order of the tables)
    ("hive", "Hive direct"),
    ("impala_nocache", "Impala direct, tuple cache off"),
    ("impala", "Impala direct, tuple cache on (as configured)"),
    ("trino", "Trino (D3 federated: Iceberg + Oracle)"),
    ("trino_lake", "Trino, lake only (not federated)"),
    ("trino_mv", "Trino + materialized view (pre-aggregation)"),
]
SHADE = "D9E2F3"


# ------------------------------------------------------------------ evidence

def ev(pattern: str, which: str = "last") -> Path:
    files = sorted(glob.glob(str(EV / pattern)))
    if not files:
        raise SystemExit(f"missing evidence: {pattern}")
    return Path(files[-1] if which == "last" else files[0])


def load(path: Path):
    return json.loads(path.read_text())


def rel(p: Path) -> str:
    return str(p.relative_to(ROOT))


def bench_runs() -> tuple[dict, dict, dict]:
    """runs[engine][query] -> list of run dicts (2026-12-12/13 benchmark), files[engine] -> source file,
    sizes[engine] -> warehouse sizes at the start of that engine's runs."""
    runs, files, sizes = {}, {}, {}
    for f in sorted(EV.glob("rfd2b_bench_20261213_*.json")):
        d = load(f)
        for key, lst in d["runs"].items():
            eng, q = key.split(":")
            runs.setdefault(eng, {})[q] = [r for r in lst if "error" not in r]
            files[eng] = f
            sizes[eng] = d.get("sizes_before", {})
    return runs, files, sizes


def med(lst, k):
    vals = [r[k] for r in lst if r.get(k) is not None and not (isinstance(r[k], float) and math.isnan(r[k]))]
    return median(vals) if vals else None


# ------------------------------------------------------------------ formatting

def f1(v, nd=1):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    return f"{v:,.{nd}f}"


def fi(v):
    return "n/a" if v is None else f"{int(v):,}"


def shade(cell, color=SHADE):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), color)
    tcPr.append(shd)


def repeat_header(row):
    trPr = row._tr.get_or_add_trPr()
    el = OxmlElement("w:tblHeader")
    el.set(qn("w:val"), "true")
    trPr.append(el)


NUMERIC = re.compile(r"^[-+]?[\d,]+(\.\d+)?x?%?$")


class Report:
    def __init__(self, toc_pages: dict[str, int] | None = None):
        self.doc = Document()
        self.toc_pages = toc_pages or {}
        self.headings: list[tuple[int, str]] = []
        self.fig = 0
        self.tab = 0
        s = self.doc.sections[0]
        s.page_height, s.page_width = Cm(29.7), Cm(21.0)
        s.left_margin = s.right_margin = Cm(2.0)
        s.top_margin = s.bottom_margin = Cm(2.0)
        st = self.doc.styles
        st["Normal"].font.name = "Calibri"
        st["Normal"].font.size = Pt(10)
        for lvl, size in ((1, 15), (2, 12), (3, 10.5)):
            h = st[f"Heading {lvl}"]
            h.font.name = "Calibri"
            h.font.size = Pt(size)
            h.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
        self._footer()

    def _footer(self):
        p = self.doc.sections[0].footer.paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        run = p.add_run()
        for tag, text in (("begin", None), (None, "PAGE"), ("end", None)):
            if tag:
                el = OxmlElement("w:fldChar")
                el.set(qn("w:fldCharType"), tag)
                run._r.append(el)
            else:
                it = OxmlElement("w:instrText")
                it.set(qn("xml:space"), "preserve")
                it.text = text
                run._r.append(it)
        run.font.size = Pt(8)

    # text
    def h(self, level: int, text: str):
        self.headings.append((level, text))
        return self.doc.add_heading(text, level=level)

    def p(self, text: str = "", bold_prefix: str | None = None, size: float | None = None, italic=False):
        para = self.doc.add_paragraph()
        if bold_prefix:
            r = para.add_run(bold_prefix)
            r.bold = True
        r = para.add_run(text)
        r.italic = italic
        if size:
            for run in para.runs:
                run.font.size = Pt(size)
        para.paragraph_format.space_after = Pt(4)
        return para

    def bullets(self, items: list[str]):
        for it in items:
            para = self.doc.add_paragraph(style="List Bullet")
            para.add_run(it)
            para.paragraph_format.space_after = Pt(1)

    def mono(self, text: str, size: float = 7.0, max_lines: int | None = None):
        lines = text.rstrip("\n").split("\n")
        if max_lines and len(lines) > max_lines:
            lines = lines[:max_lines] + [f"... ({len(text.splitlines()) - max_lines} more lines in the source file)"]
        for ln in lines:
            para = self.doc.add_paragraph()
            para.paragraph_format.space_after = Pt(0)
            para.paragraph_format.space_before = Pt(0)
            para.paragraph_format.line_spacing = 1.0
            r = para.add_run(ln[:150] if ln else " ")
            r.font.name = "Courier New"
            r._element.rPr.rFonts.set(qn("w:eastAsia"), "Courier New")
            r.font.size = Pt(size)

    def page_break(self):
        self.doc.add_paragraph().add_run().add_break(WD_BREAK.PAGE)

    # tables
    def table(self, header: list[str], rows: list[list], source: str | list[str], caption: str | None = None,
              widths: list[float] | None = None, font: float = 8.0):
        self.tab += 1
        if caption:
            cp = self.doc.add_paragraph()
            r = cp.add_run(f"Table {self.tab}. {caption}")
            r.bold = True
            r.font.size = Pt(9)
            cp.paragraph_format.space_after = Pt(2)
            cp.paragraph_format.keep_with_next = True
        t = self.doc.add_table(rows=1, cols=len(header))
        t.style = "Table Grid"
        t.alignment = WD_TABLE_ALIGNMENT.CENTER
        for i, htext in enumerate(header):
            c = t.rows[0].cells[i]
            c.text = ""
            run = c.paragraphs[0].add_run(htext)
            run.bold = True
            run.font.size = Pt(font)
            shade(c)
        repeat_header(t.rows[0])
        for row in rows:
            cells = t.add_row().cells
            for i, v in enumerate(row):
                s = "" if v is None else str(v)
                cells[i].text = ""
                para = cells[i].paragraphs[0]
                run = para.add_run(s)
                run.font.size = Pt(font)
                if i > 0 and NUMERIC.match(s.replace(" ", "")):
                    para.alignment = WD_ALIGN_PARAGRAPH.RIGHT
        if not widths:   # proportional to the longest text in each column, 17 cm in all
            texts = [header] + [["" if v is None else str(v) for v in r] for r in rows]
            weight = [min(max(max(len(r[i]) for r in texts), 7), 42) for i in range(len(header))]
            widths = [17.0 * w / sum(weight) for w in weight]
        t.autofit = False
        tblPr = t._tbl.tblPr
        lay = OxmlElement("w:tblLayout")
        lay.set(qn("w:type"), "fixed")
        tblPr.append(lay)
        for i, w in enumerate(widths):
            t.columns[i].width = Cm(w)
        for row in t.rows:
            for i, w in enumerate(widths):
                row.cells[i].width = Cm(w)
        srcs = source if isinstance(source, list) else [source]
        fn = self.doc.add_paragraph()
        r = fn.add_run("Source: " + "; ".join(srcs))
        r.italic = True
        r.font.size = Pt(7)
        fn.paragraph_format.space_after = Pt(8)
        return t

    def image(self, path: Path, width_cm: float, caption: str, source: str):
        self.fig += 1
        self.doc.add_picture(str(path), width=Cm(width_cm))
        self.doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
        cp = self.doc.add_paragraph()
        r = cp.add_run(f"Figure {self.fig}. {caption} Source: {source}")
        r.italic = True
        r.font.size = Pt(7.5)
        cp.alignment = WD_ALIGN_PARAGRAPH.CENTER

    def contents(self, entries: list[tuple[int, str]]):
        self.doc.add_heading("Contents", level=1)
        for lvl, text in entries:
            if lvl > 2:
                continue
            para = self.doc.add_paragraph()
            para.paragraph_format.space_after = Pt(1)
            para.paragraph_format.left_indent = Cm(0.6 * (lvl - 1))
            para.paragraph_format.tab_stops.add_tab_stop(Cm(16.5))
            pg = self.toc_pages.get(text)
            r = para.add_run(f"{text}\t{pg if pg else ''}")
            r.font.size = Pt(9.5 if lvl == 1 else 9)
            r.bold = lvl == 1


# ------------------------------------------------------------------ charts

def bar_chart(labels, values, title, path: Path, unit="s", log=False):
    fig, ax = plt.subplots(figsize=(7.2, 2.6 + 0.25 * len(labels)), dpi=160)
    y = range(len(labels))
    bars = ax.barh(list(y), values, color="#2F5D8A")
    ax.set_yticks(list(y))
    ax.set_yticklabels(labels, fontsize=8)
    ax.invert_yaxis()
    ax.set_xlabel(f"median wall time ({unit})", fontsize=8)
    if log:
        ax.set_xscale("log")
    ax.set_title(title, fontsize=9)
    for b, v in zip(bars, values):
        ax.text(b.get_width(), b.get_y() + b.get_height() / 2, f" {v:,.1f}", va="center", fontsize=7.5)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(axis="x", labelsize=7.5)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def latency_chart(levels, p50, p95, p99, path: Path):
    fig, ax = plt.subplots(figsize=(6.5, 3.0), dpi=160)
    for vals, lab, st in ((p50, "p50", "-o"), (p95, "p95", "-s"), (p99, "p99", "-^")):
        ax.plot(levels, vals, st, label=lab, linewidth=1.5, markersize=4)
    ax.set_xlabel("concurrent callers", fontsize=8)
    ax.set_ylabel("latency (s)", fontsize=8)
    ax.legend(fontsize=7.5)
    ax.grid(alpha=0.3)
    ax.tick_params(labelsize=7.5)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


# ------------------------------------------------------------------ helpers for plans

def trino_plan_excerpt(text: str, max_lines: int = 60) -> str:
    keep = re.compile(r"(Fragment \d|ScanFilterProject\[|TableScan\[|ScanProject\[|ScanFilter\[|InnerJoin\[|LeftJoin\[|"
                      r"CrossJoin|Aggregate\[|Window\[|TopN|RemoteSource|dynamicFilterAssignments|table = |"
                      r"Distribution: |Input: \d)")
    out = []
    for ln in text.splitlines():
        if keep.search(ln) and "Estimates" not in ln:
            ln = re.sub(r"\s+CPU:.*$", "", ln.rstrip())
            out.append(ln[:140])
    return "\n".join(out[:max_lines])


def impala_exec_summary(text: str) -> str:
    lines = text.splitlines()
    try:
        i = next(k for k, ln in enumerate(lines) if ln.startswith("Operator ") and "#Hosts" in ln)
    except StopIteration:
        return "(ExecSummary not found)"
    out = []
    for ln in lines[i:]:
        if not ln.strip():
            break
        out.append(ln.rstrip())
    return "\n".join(out)


def hive_tez_summary(text: str) -> str:
    lines = [ln.replace("INFO  : ", "") for ln in text.splitlines()]
    try:
        i = next(k for k, ln in enumerate(lines) if "VERTICES" in ln and "DURATION" in ln)
    except StopIteration:
        return "(Tez summary not found)"
    out = []
    for ln in lines[i:i + 12]:
        if out and not ln.strip():
            break
        out.append(ln.rstrip())
    return "\n".join(out)


# ------------------------------------------------------------------ the report

def git(*args) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def build(toc_pages: dict[str, int] | None) -> tuple[Path, list[tuple[int, str]]]:
    R = Report(toc_pages)
    runs, bfiles, sizes = bench_runs()
    chk_f = ev("rfd2b_checksums_*.json")
    chk = load(chk_f)
    mv_f = ev("rfd2b_mv_*.json")
    mv = load(mv_f)
    val_f = {e: ev(f"rfd2b_validate_{e}_*.json") for e in ("trino", "impala", "hive")}
    stats_f = {e: ev(f"rfd2b_stats_{e}_*.json") for e in ("trino", "impala", "hive")}
    src_files = sorted(EV.glob("rfd2b_sources_*.json"))
    gen_f = ev("gen_runs_*.json")
    gen = load(gen_f)
    rep_f = EV / "rfd2b_bench_20261214_110745.json"
    rep = load(rep_f)
    smp_f = ev("report_samples_*.json")
    smp = load(smp_f)
    peru_f = ev("d6_per_user_*.json")
    peru = load(peru_f)
    hivemem_f = ev("d6_hive_memory_*.json")
    gov_b_f, gov_a_f = ev("governance_before_20261214_*.json"), ev("governance_after_20261214_*.json")
    gov_b, gov_a = load(gov_b_f), load(gov_a_f)
    d3u_f = ev("d3_by_user_*.json")
    d3u = load(d3u_f)
    oby_f = ev("onboard_year_test_*.json")
    oby = load(oby_f)
    rbac_f = ev("rbac_denial_*.json")
    rbac = load(rbac_f)
    rec_f = ev("analyst_counts_reconcile_*.json")
    rec = load(rec_f)
    d7l_f = ev("d7_params_local_*.json")
    d7l = load(d7l_f)
    d7load = sorted(EV.glob("d7_load_*.json"))
    d7par = sorted(EV.glob("d7_params_2*.json"))
    cdv_b = [ev("rfd_cdv_load_times_before_*.json", "first"), ev("rfd_cdv_load_times_before_*.json")]
    cdv_a = [ev("rfd_cdv_load_times_after_*.json", "first"), ev("rfd_cdv_load_times_after_*.json")]
    cdv_inv_f = ev("rfd_cdv_load_times_invoker_*.json")
    cdv_an_f = ev("rfd_cdv_governance_analyst_*.json")
    head = git("rev-parse", "--short", "HEAD")

    all_at = []
    for f in EV.glob("*.json"):
        try:
            d = load(f)
        except Exception:  # noqa: BLE001
            continue
        for k in ("at", "started"):
            if isinstance(d, dict) and isinstance(d.get(k), str) and d[k][:4] == "2026":
                all_at.append(d[k][:10])
    first_day, last_day = min(all_at), max(all_at)

    # ---------- 1. title page
    for _ in range(6):
        R.doc.add_paragraph()
    t = R.doc.add_paragraph()
    t.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = t.add_run("Data Federation PoC: Benchmark and Evidence Report")
    r.bold = True
    r.font.size = Pt(22)
    r.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
    for line in (f"Measurements: {first_day} to {last_day} (UTC)",
                 "Environment: Cloudera on AWS, Cloudera Data Warehouse (Hive LLAP, Impala, Trino 481), "
                 "Cloudera AI, Cloudera Data Engineering; Oracle Free and MySQL 8 on EC2",
                 "Data: synthetic (2,000,000,002 transactions generated from aggregate Spend parameters)",
                 f"Version: git commit {head} (branch demo/trino-federation), built {datetime.utcnow():%Y-%m-%d %H:%M} UTC"):
        para = R.doc.add_paragraph()
        para.alignment = WD_ALIGN_PARAGRAPH.CENTER
        rr = para.add_run(line)
        rr.font.size = Pt(10.5)
    R.page_break()

    # contents (filled in pass 2)
    toc_entries = (toc_pages or {}).get("__entries__") or []
    R.contents(toc_entries)
    R.page_break()

    # medians used across the report
    def m(eng, q, k="wall_s"):
        return med(runs.get(eng, {}).get(q, []), k)

    d3 = {e: m(e, "d3") for e, _ in ENGINES}
    d4 = {e: m(e, "d4") for e, _ in ENGINES}
    sp = lambda a, b: a / b if a and b else None  # noqa: E731

    # ---------- 2. executive summary
    R.h(1, "1. Executive summary")
    R.p("In scope (agreed with the bank): UC1 sources (Hive/Iceberg, Oracle, MySQL); UC2 D3 federated query; "
        "UC3 D4-D6 (heavy query, direct vs federation benchmark, memory/CPU, per user); UC4 D7 REST API; "
        "UC6 RBAC, masking, row filter; UC7 BI on Cloudera Data Visualization. Out of scope: UC5, UC8, Azure, Tableau.",
        bold_prefix="Scope. ")
    R.table(["Result", "Value", "Basis"], [
        ["D3 (federated) Trino vs Hive direct", f"{sp(d3['hive'], d3['trino']):.1f}x", f"median {f1(d3['trino'])} s vs {f1(d3['hive'])} s"],
        ["D3 Trino vs Impala direct (tuple cache off)", f"{sp(d3['impala_nocache'], d3['trino']):.1f}x", f"median {f1(d3['trino'])} s vs {f1(d3['impala_nocache'])} s"],
        ["D4 (heavy) Trino vs Hive direct", f"{sp(d4['hive'], d4['trino']):.1f}x", f"median {f1(d4['trino'])} s vs {f1(d4['hive'])} s"],
        ["D4 Trino vs Impala direct (tuple cache off)", f"{sp(d4['impala_nocache'], d4['trino']):.1f}x", f"median {f1(d4['trino'])} s vs {f1(d4['impala_nocache'])} s"],
        ["10x: D3 without the Oracle hop vs Hive", f"{sp(d3['hive'], d3['trino_lake']):.1f}x", "not federated (lake copy of the customer master)"],
        ["10x: D4 with the materialized view vs Hive", f"{sp(d4['hive'], d4['trino_mv']):.1f}x", "pre-aggregation, labelled; refreshed in " + f1(mv['refresh_s']) + " s"],
    ], [rel(f) for f in sorted(set(bfiles.values()))] + [rel(mv_f)], "Headline results (equal compute: 32 worker vCPU per engine)",
       widths=[7.0, 2.2, 7.8])
    gp = [c for c in gov_a["profiles"]["analyst"].values() if isinstance(c, dict)]
    R.p("D7 REST API: " + (
        "see section 8." if d7load else
        "the model fed-spend-api was built, but no deployment reached 'deployed' on either resource group, so the load test "
        "was not run. The function itself answers in "
        f"{d7l['calls'][0]['server']['elapsed_ms'] / 1000:.1f} s (Trino elapsed) when run locally."), bold_prefix="")
    R.p("Governance (UC6): passed. The analyst sees hashed email, the last 4 card digits, US-resident customers only "
        "on Oracle and on the lake copy, on Trino, Impala and Hive; the manager's results are unchanged before and after.")
    R.p("Caveats. 10x is not reached by the engine alone on equal compute: D3 is partly bound by the Oracle hop and D4 is "
        "CPU-bound on 32 vCPU. Hive's warm runs read from its cache; Impala's tuple cache serves repeats (reported separately). "
        "Hive and Impala read the lake copy of the customer master in D3; only Trino does the Oracle hop. Hive per-query "
        "memory is not measurable in LLAP mode. The 3-worker Trino figures are an extrapolation, not a measurement. "
        "The REST API load test is missing (deployment and authentication blocked).", bold_prefix="")
    R.page_break()

    # ---------- 3. environment and method
    R.h(1, "2. Environment and method")
    vw = {e: load(ev(f"vw_baseline_{p}*.json")) for e, p in (("hive", "compute"), ("impala", "impala"), ("trino", "trino"))}
    env_rows = []
    for eng, label in (("hive", "Hive (LLAP)"), ("impala", "Impala"), ("trino", "Trino")):
        s = sizes.get(eng, {}).get(eng, {})
        nodes = s.get("workers_active") if eng == "trino" else s.get("node_count")
        env_rows.append([label, vw[eng]["name"], vw[eng]["instanceType"], fi(nodes), fi((nodes or 0) * 16),
                         f"{s.get('min_groups')}-{s.get('max_groups')}" if eng != "trino" else "0-0 (none)"])
    R.table(["Warehouse", "Name", "Instance", "Workers / executors during runs", "Worker vCPU", "Autoscaling groups"],
            env_rows, [rel(bfiles['hive']), rel(bfiles['impala_nocache']), rel(bfiles['trino']), "vw_baseline_*.json", "federation/rfd/SIZING.md"],
            "Warehouses during the benchmark (r5d.4xlarge: 16 vCPU, 128 GiB)")
    R.bullets([
        "Equal compute: every engine ran on 2 r5d.4xlarge workers (32 vCPU); size changes and their reverts are in the appendix.",
        "Each warehouse was suspended and started first (empties its data caches); then D3 x3 and D4 x3. Run 1 is cold, runs 2-3 warm; tables give the median of 3.",
        "Caches: Hive query results cache off; Impala tuple cache on as configured, and a separate run set with it off (ENABLE_TUPLE_CACHE=0); Trino has no result cache.",
        "Statistics: ANALYZE / COMPUTE STATS on all five tables on all three engines before the runs (section 3).",
        "Result equivalence: row counts and column sums compared across engines (section 4).",
    ])

    # ---------- 4. data
    R.h(1, "3. Data")
    R.p("txn_fact (Iceberg, partitioned by month of txn_date) with four dimensions, generated by the CDE job "
        "rsingh-spend-anl-fed-generate from aggregate Spend parameters; Oracle FED_DEMO.CUSTOMER_PROFILE and MySQL "
        "fed_demo.merchant_master are the systems of record for customers and merchants.")
    gen_rows = []
    for rid, g in gen["runs"].items():
        t0 = datetime.fromisoformat(g["started"].replace("Z", "+00:00"))
        t1 = datetime.fromisoformat(g["ended"].replace("Z", "+00:00"))
        gen_rows.append([rid, f"{g['fraction'] * 100:g}%", g["status"], g["started"][:16].replace("T", " "),
                         f1((t1 - t0).total_seconds() / 60), fi(g["months_logged"]), fi(g["rows_logged"])])
    R.table(["CDE run", "Fraction", "Status", "Started (UTC)", "Wall min", "Months in the retrieved log", "Rows in the retrieved log"],
            gen_rows, [rel(gen_f), "federation/rfd/logs/cde_run_<id>.log"],
            "Generation runs (1% / 10% / full); the retrieved driver logs miss a few months, so totals come from the validation below",
            widths=[1.5, 1.6, 2.2, 3.3, 1.6, 3.2, 3.6])
    vrows = []
    for e, f in val_f.items():
        for r in load(f):
            vrows.append([e, r["query"], "pass" if r["pass"] else "FAIL", r["result"][:110]])
    R.table(["Engine", "Check", "Result", "Detail"], vrows, [rel(f) for f in val_f.values()],
            "Validation on three engines (counts, category shares, planted stories)", font=7.5)
    srows = []
    for e, f in stats_f.items():
        for r in load(f):
            srows.append([e, r["table"], r["stmt"][:60], f1(r["seconds"])])
    R.table(["Engine", "Table", "Statement", "Seconds"], srows, [rel(f) for f in stats_f.values()], "Statistics", font=7.5)
    lrows = []
    for f in src_files:
        for r in load(f):
            lrows.append([r["kind"], fi(r["rows_inserted"]), fi(r["target_rows"]), f1(r["insert_s"]), fi(r["rows_per_s"]),
                          f1(r["after"]["oracle_user_gb"], 2), f1(r["after"]["ec2_free_pct"])])
    R.table(["Source load", "Rows inserted", "Target rows", "Insert s", "Rows/s", "Oracle user GB after", "EC2 free % after"],
            lrows, [rel(f) for f in src_files], "Oracle and MySQL loads")
    stories = [ln for ln in (RFD / "DATA_STORIES.md").read_text().splitlines() if re.match(r"^\| \d+ \|", ln)]
    R.table(["#", "Planted story", "Where"], [[c.strip() for c in ln.strip("|").split("|")[:3]] for ln in stories],
            "federation/rfd/DATA_STORIES.md (verified by the validation table above)", "Planted data stories")

    # ---------- 5. per query
    def engine_table(q):
        rows = []
        for eng, label in ENGINES:
            for r in runs.get(eng, {}).get(q, []):
                mem = "not measurable (LLAP)" if eng == "hive" else f1((r.get("peak_mem_bytes") or float("nan")) / 1e9, 2)
                rows.append([label, ["cold", "warm 1", "warm 2"][r["run"] - 1], f1(r["wall_s"]), f1(r["scanned_bytes"] / 1e9, 2),
                             f1(r["cpu_s"]), mem, fi(r.get("input_rows")) if r.get("input_rows") else "n/a", fi(r["row_count"])])
        return rows

    def speed_rows(q, meds):
        rows = []
        for eng, label in ENGINES:
            v = meds.get(eng)
            if v is None:
                continue
            rows.append([label, f1(v), f"{meds['hive'] / v:.2f}x", f"{meds['impala_nocache'] / v:.2f}x"])
        return rows

    for q, title, sqlfile in (("d3", "4. D3: federated join (lake + Oracle), rolling 90 days, tiering", "d3_federated.sql"),
                              ("d4", "5. D4: 5-way join, SUM / AVG, RANK and 3-month moving average", "d4_heavy.sql")):
        R.page_break()
        R.h(1, title)
        meds = d3 if q == "d3" else d4
        R.h(2, f"{q.upper()} SQL")
        R.mono((RFD / sqlfile).read_text(), size=6.5)
        R.p(f"Source: federation/rfd/{sqlfile}", size=7, italic=True)
        if q == "d3":
            R.p("Hive and Impala read the lake copy of the customer master (customer_dim, the same 2M rows); they cannot reach "
                "Oracle. Only Trino does the Oracle hop.", bold_prefix="Note. ")
        R.h(2, f"{q.upper()} result sample and checksums")
        sm = smp[q]
        fmt = lambda v: (f1(v, 0) if abs(v) >= 1e5 else f1(v, 2)) if isinstance(v, float) else (fi(v) if isinstance(v, int) else v)  # noqa: E731
        R.table([c.replace("_", " ") for c in sm["columns"]], [[fmt(v) for v in r] for r in sm["first_10"]],
                rel(smp_f), f"First 10 rows (Trino, {sm['row_count']:,} rows in all)", font=6)
        c = chk[q]
        crow = [[k, fi(v["rows"])] + [f1(v[x], 2) if isinstance(v[x], float) else fi(v[x]) for x in v if x not in ("rows", "wall_s")]
                for k, v in c.items() if isinstance(v, dict)]
        cols = [x for x in next(v for v in c.values() if isinstance(v, dict)) if x not in ("rows", "wall_s")]
        R.table(["Engine", "Rows"] + cols, crow, rel(chk_f), f"Result checksums per engine (equal: {c['equal']})")
        R.h(2, f"{q.upper()} runs per engine")
        R.table(["Engine", "Run", "Wall s", "Data read GB", "CPU s", "Peak memory GB", "Rows processed", "Result rows"],
                engine_table(q), [rel(f) for f in sorted(set(bfiles.values()))], f"{q.upper()}: every run", font=7,
                widths=[4.6, 1.3, 1.4, 1.7, 1.5, 2.0, 2.4, 1.4])
        R.table(["Engine", "Median wall s", "Speed-up vs Hive", "Speed-up vs Impala (tuple cache off)"], speed_rows(q, meds),
                [rel(f) for f in sorted(set(bfiles.values()))], f"{q.upper()}: speed-ups (median of 3)", widths=[7.0, 3.0, 3.0, 3.3])
        png = TMP / f"{q}_bars.png"
        labs = [label for eng, label in ENGINES if meds.get(eng) is not None]
        vals = [meds[eng] for eng, _ in ENGINES if meds.get(eng) is not None]
        bar_chart(labs, vals, f"{q.upper()}: median wall time per engine (log scale)", png, log=True)
        R.image(png, 16, f"{q.upper()} median wall time.", "the bench files above")
        R.h(2, f"{q.upper()} plan evidence")
        tp = ev(f"trino_explain_analyze_{q}_2b.txt")
        R.p("Trino EXPLAIN ANALYZE, key operators: the Iceberg scan with the date, status, zone and category filters pushed "
            "into it; dynamic filters from the joins; " + ("the Oracle scan reading only the projected columns of "
            "customer_profile; " if q == "d3" else "") + "join distribution (broadcast of the small dimensions).", size=9)
        R.mono(trino_plan_excerpt(tp.read_text()), size=6.0, max_lines=55)
        R.p(f"Source: {rel(tp)}", size=7, italic=True)
        ip = ev(f"impala_profile_{q}_2b_nocache_run1.txt")
        R.p("Impala ExecSummary (tuple cache off, cold run): time and peak memory per operator.", size=9)
        R.mono(impala_exec_summary(ip.read_text()), size=5.5, max_lines=40)
        R.p(f"Source: {rel(ip)}", size=7, italic=True)
        hp = ev(f"hive_tez_log_{q}_2b_run1.txt")
        R.p("Hive Tez summary (cold run): vertex durations and record counts; the Map vertex reads all 2B rows.", size=9)
        R.mono(hive_tez_summary(hp.read_text()), size=6.0)
        R.p(f"Source: {rel(hp)}", size=7, italic=True)
        if q == "d4":
            R.h(2, "Materialized view (pre-aggregation, labelled)")
            R.table(["Item", "Value"], [["Materialized view", mv["mv"]], ["Rows", fi(mv["rows"])], ["Create s", f1(mv["create_s"])],
                                        ["Refresh s", f1(mv["refresh_s"])], ["D4 on the MV, median wall s", f1(d4["trino_mv"], 2)]],
                    [rel(mv_f), rel(bfiles["trino_mv"])], "D4 monthly aggregate as an Iceberg materialized view")
            R.p("This is acceleration by pre-computation, not the engine: it is only as fresh as its last refresh.", italic=True)

    # ---------- 6. scaling
    R.page_break()
    R.h(1, "6. Scaling: 2 against 3 Trino workers")
    R.p("The 3-worker run was not measured: the CLI resize was accepted but not applied, and the run was skipped by decision "
        "(SIZING.md row 10). The 3-worker figures below are an extrapolation from the 2-worker measurement, not a measurement.",
        bold_prefix="Not measured. ")
    hop = d3["trino"] - d3["trino_lake"]
    R.table(["Query", "2 workers, measured median s", "Assumption", "3 workers, extrapolated s"], [
        ["D3", f1(d3["trino"]), f"lake work {f1(d3['trino_lake'])} s scales x 2/3; the Oracle hop {f1(hop)} s does not", f1(d3["trino_lake"] * 2 / 3 + hop)],
        ["D4", f1(d4["trino"]), "CPU-bound, scales x 2/3 (best case)", f1(d4["trino"] * 2 / 3)],
    ], [rel(bfiles["trino"])], "3-worker extrapolation (labelled)")
    rr = []
    for q in ("d3", "d4"):
        a, b = runs["trino"][q], [x for x in rep["runs"][f"trino:{q}"] if "error" not in x]
        for label, lst in (("2026-12-12", a), ("2026-12-14", b)):
            rr.append([q.upper(), label, f1(lst[0]["wall_s"]), f1(med(lst, "wall_s")), f1(med(lst, "cpu_s")),
                       f1(med(lst, "peak_mem_bytes") / 1e9, 2), f1(med(lst, "scanned_bytes") / 1e9, 2)])
    R.table(["Query", "Day", "Cold s", "Median s", "Median CPU s", "Median peak GB", "Read GB"], rr,
            [rel(bfiles["trino"]), rel(rep_f)], "Run-to-run repeat on 2 workers")

    # ---------- 7. D6
    R.h(1, "7. D6: consumption")
    R.h(2, "Per query (benchmark medians)")
    pq = []
    for eng, label in ENGINES:
        for q in ("d3", "d4"):
            lst = runs.get(eng, {}).get(q)
            if not lst:
                continue
            pk = "not measurable (LLAP)" if eng == "hive" else f1(med(lst, "peak_mem_bytes") / 1e9, 2)
            pq.append([label, q.upper(), f1(med(lst, "cpu_s")), pk, f1(med(lst, "scanned_bytes") / 1e9, 2)])
    R.table(["Engine", "Query", "CPU s", "Peak memory GB", "Data read GB"], pq, [rel(f) for f in sorted(set(bfiles.values()))],
            "Per query, median of 3 runs")
    R.h(2, "Per user (durable logs)")
    ut = [[r["query_user"], r["source"], fi(r["queries"]), f1(r["wall_s"]), f1(r["cpu_s"]), f1(r["peak_mem_gb"], 3), f1(r["read_gb"], 2)]
          for r in peru["trino_by_user_source"]]
    R.table(["User", "Source", "Queries", "Wall s", "CPU s", "Max peak memory GB", "Read GB"], ut, rel(peru_f),
            "Trino, from iceberg.rsingh_spend_anl_fed.trino_query_log (rsingh = manager and PoC service user; federal02 = analyst)")
    it = [[r["db_user"], fi(r["queries"]), f1(r["wall_s"]), "n/a", f1(r["peak_mem_gb"], 3), f1(r["read_gb"], 2)] for r in peru["impala_by_user"]]
    R.table(["User", "Queries", "Wall s", "CPU s", "Max per-node peak GB", "Read GB"], it, rel(peru_f),
            "Impala, from sys.impala_query_log (queries on rsingh_spend_anl_fed; the log has no CPU column)")
    R.h(2, "Hive memory")
    R.p(load(hivemem_f)["why"] + " " + load(hivemem_f)["consequence"])
    R.p(f"Source: {rel(hivemem_f)}", size=7, italic=True)

    # ---------- 8. D7
    R.page_break()
    R.h(1, "8. D7: REST API")
    R.p("CAI model fed-spend-api (project rsingh-fed-api) runs D3 through Trino with bind parameters zone, category, "
        "min_spend and days, and returns the rows, the Trino query id and Trino's own timings.")
    R.mono(json.dumps({"accessKey": "<model access key>", "request": d7l["calls"][0]["request"]}, indent=1), size=7)
    pr = [[json.dumps(c["request"]), fi(c["row_count"]), fi(c["customers"]), f1(c["spend_90d_sum"], 0),
           fi(c["server"]["elapsed_ms"]), fi(c["server"]["cpu_ms"]), c["trino_query_id"]] for c in d7l["calls"]]
    R.table(["Request", "Rows", "Customers", "Spend 90 d INR", "Trino elapsed ms", "Trino CPU ms", "Trino query id"], pr, rel(d7l_f),
            "Parameters change the payload (the API function run locally against Trino)", font=8,
            widths=[3.5, 1.0, 1.7, 2.4, 1.6, 1.5, 5.3])
    if d7load:
        L = load(d7load[-1])
        lv = sorted(L["levels"], key=int)
        rows = [[lv_, fi(L["levels"][lv_]["summary"]["requests"]), f1(L["levels"][lv_]["summary"]["p50_s"], 2),
                 f1(L["levels"][lv_]["summary"]["p95_s"], 2), f1(L["levels"][lv_]["summary"]["p99_s"], 2),
                 f1(L["levels"][lv_]["summary"]["throughput_rps"], 3), f1(L["levels"][lv_]["summary"]["error_rate"] * 100, 1),
                 f1(L["levels"][lv_]["summary"]["trino_queued_median_s"], 2)] for lv_ in lv]
        R.table(["Callers", "Requests", "p50 s", "p95 s", "p99 s", "Req/s", "Errors %", "Trino queued median s"], rows,
                rel(d7load[-1]), "Load test, 60 s per level")
        png = TMP / "d7_latency.png"
        latency_chart([int(x) for x in lv], [L["levels"][x]["summary"]["p50_s"] for x in lv],
                      [L["levels"][x]["summary"]["p95_s"] for x in lv], [L["levels"][x]["summary"]["p99_s"] for x in lv], png)
        R.image(png, 14, "API latency by concurrency.", rel(d7load[-1]))
    else:
        dlog = [ln for ln in (RFD / "D7_API.md").read_text().splitlines() if re.match(r"^\| \d\d:\d\d-", ln)]
        att = [ln for ln in dlog if "replica" in ln]
        R.table(["Time (UTC)", "Attempt", "Result"], [[c.strip().replace("**", "").replace("`", "") for c in ln.strip("|").split("|")[:3]] for ln in dlog],
                "federation/rfd/D7_API.md", "Deployment attempts, 2026-12-14", font=8, widths=[2.4, 8.0, 6.6])
        R.p(f"Not run. None of the {len(att)} deployment attempts above left 'deploying': three resource groups (3, 1 and the "
            "models' default 0), and once with the sub-ledger's CAI workloads stopped (about 5 of the ~13 vCPU per-user quota "
            "in use). In the same workspace a new subledger-scorer deployment reached 'deployed' in under a minute, so neither "
            "the quota nor the resource group is the cause; the fed-spend-api replica most likely fails at start-up, and the API "
            "exposes no replica logs to confirm it. Calls returned HTTP 403 while no replica was running. No load-test numbers "
            "or CAI monitoring screenshots exist.", bold_prefix="Load test and monitoring: ")
    R.p("Identity: the caller is authenticated by CAI (model access key + API key). Inside, the model logs in to Trino as one "
        "service user, so every call is authorised, masked and audited as that user, not as the caller; the caller's own "
        "Ranger policies do not apply through this API.", bold_prefix="Identity caveat. ")

    # ---------- 9. governance
    R.page_break()
    R.h(1, "9. Governance (UC6)")
    pol = []
    for f in sorted((RFD / "ranger").glob("*.json")):
        d = load(f)
        kind = {0: "access", 1: "mask", 2: "row filter"}[d.get("policyType", 0)]
        res = "; ".join(f"{k}={','.join(v['values'])}" for k, v in d["resources"].items())
        pol.append([d["name"], d["service"], kind, res[:70]])
    R.table(["Policy (new, PoC-scoped)", "Service", "Type", "Resource"], pol, "federation/rfd/ranger/*.json", "Ranger resource policies", font=7)
    R.p("Reused tag policies (existing, not copied): PII_HASH (email, full_name), PII_LAST_4 (mobile), dp_creditcard "
        "(credit_card) on customer_dim; the analyst user was added to them on 2026-12-14 (federation/rfd/GOVERNANCE.md section 3).")
    gr = []
    for role in ("manager", "analyst"):
        for lab, g in (("before", gov_b), ("after", gov_a)):
            pr_ = g["profiles"][role]
            o = pr_["trino_oracle"]
            cnt = pr_["trino_oracle_rows"]
            gr.append([role, lab, fi(len(o.get("rows", []))), (o.get("rows") or [["", "", ""]])[0][2][:24],
                       (o.get("rows") or [["", "", "", ""]])[0][3], fi(len(cnt.get("rows", []))),
                       ", ".join(f"{r[0]} {int(r[1]):,}" for r in cnt.get("rows", [])[:3])])
    R.table(["Profile", "Run", "Oracle rows (6 asked)", "First email", "First card", "Countries", "Rows by country (top 3)"], gr,
            [rel(gov_b_f), rel(gov_a_f)], "Same query, manager and analyst, before and after the Oracle masks and row filter", font=7,
            widths=[1.7, 1.3, 1.9, 4.0, 3.0, 1.6, 3.5])
    rows = []
    for role in ("manager", "analyst"):
        for k, v in d3u["profiles"][role].items():
            if k == "user":
                continue
            rows.append([role, k.replace("_", " "), fi(v.get("rows")), fi(v.get("customers")), f1(v.get("spend_90d_sum"), 0)])
    R.table(["Profile", "Engine and source", "Rows", "Customers", "Spend 90 d INR"], rows, rel(d3u_f),
            "D3 per profile: the US row filter on Oracle and on the lake copy, on every engine")
    oy = [[k.replace("_", " "), ", ".join(r[1] for r in v.get("rows", []))] for k, v in oby["results"].items()]
    R.table(["Profile and engine", "onboard_date of customers 1, 2, 51"], oy, rel(oby_f), "Year-only mask on onboard_date")
    rb = [[k, v["sql"], (v.get("error") or f"rows {v.get('rows')}")[:90]] for k, v in rbac["tests"].items()]
    R.table(["Test", "SQL (analyst)", "Result"], rb, rel(rbac_f), "RBAC: outside the grant vs inside", font=7)
    rq = [[k.replace("_", " "), fi(int(v["value"])) if str(v["value"]).isdigit() else v["value"]] for k, v in rec["queries"].items()]
    R.table(["Count (manager, explicit US filter)", "Value"], rq, rel(rec_f),
            "Why D3 shows 21,810 US customers and the dashboard 15,825 (different window and filters)")
    R.bullets([
        "SECURITY INVOKER: the dashboard views were Trino's default SECURITY DEFINER and read their sources as the owner, so the "
        "analyst saw clear data through them; all four were recreated SECURITY INVOKER (GOVERNANCE.md section 4).",
        "PII_YEAR: the shared policy's Hive expression fails in Trino (Trino applies cm_hive masks to the iceberg catalog). The "
        "shared policy is unchanged; the PoC column uses its own cross-engine mask (table above).",
    ])

    # ---------- 10. BI
    R.page_break()
    R.h(1, "10. BI on Cloudera Data Visualization (UC7)")
    dash = sorted({r["dashboard"] for r in load(cdv_inv_f)}) + sorted({r["dashboard"] for r in load(cdv_an_f)})
    R.table(["Dashboard", "Visuals"], [[dname, fi(sum(1 for r in load(cdv_inv_f) + load(cdv_an_f) if r["dashboard"] == dname))] for dname in dash],
            [rel(cdv_inv_f), rel(cdv_an_f)], "Dashboards (workspace RFD PoC)")
    before = {r["visual"]: r["seconds"] for f in cdv_b for r in load(f)}
    after = {r["visual"]: (r["seconds"], r["dashboard"]) for f in cdv_a for r in load(f)}
    # the pre-aggregate backs the Executive visuals and the ATM share; the other Operations visuals did
    # not change their query and came back from the CDV result cache, so they are not compared
    ba = [[v, f1(before[v]), f1(after[v][0])] for v in before
          if v in after and ("Executive" in after[v][1] or v.startswith("ATM share"))]
    R.table(["Executive / Operations visual", "Before s (Trino view)", "After s (pre-aggregate)"], ba,
            [rel(f) for f in cdv_b + cdv_a], "First load before and after the labelled pre-aggregate (visuals it backs)")
    lt = [[r["dashboard"].replace("RFD PoC - ", ""), r["visual"][:60], f1(r["seconds"]), fi(r["rows"])] for r in load(cdv_inv_f)]
    R.table(["Dashboard", "Visual", "Seconds", "Rows"], lt, rel(cdv_inv_f), "All visuals after the SECURITY INVOKER change", font=7)
    an = [[r["visual"][:60], f1(r["seconds"]), str(r["first"])[:60]] for r in load(cdv_an_f)]
    R.table(["Analyst visual", "Seconds", "First row"], an, rel(cdv_an_f), "The analyst view (connection logs in as the analyst)", font=7)
    R.p("Screenshots: not included. The browser session needed to capture CDV pages headlessly was not available.", italic=True)

    # ---------- 11. findings
    R.page_break()
    R.h(1, "11. Findings and caveats")
    R.bullets([
        f"10x: not reached by the engine alone on equal compute (D3 {sp(d3['hive'], d3['trino']):.1f}x / {sp(d3['impala_nocache'], d3['trino']):.1f}x, "
        f"D4 {sp(d4['hive'], d4['trino']):.1f}x / {sp(d4['impala_nocache'], d4['trino']):.1f}x vs Hive / Impala). Reached without the Oracle hop "
        f"({sp(d3['hive'], d3['trino_lake']):.1f}x) and with the labelled materialized view ({sp(d4['hive'], d4['trino_mv']):.0f}x).",
        f"The Oracle hop costs {f1(hop)} s of D3's {f1(d3['trino'])} s median (federated minus lake-only).",
        f"D4 is CPU-bound: Trino used {f1(med(runs['trino']['d4'], 'cpu_s'))} CPU s in a {f1(d4['trino'])} s median on 32 vCPU.",
        "Hive's warm runs read from its cache (data read falls to about 0 GB); its speed-ups use the medians, which include warm runs.",
        "Impala's tuple cache serves a repeated D4 in about 1 s; the speed-ups use the tuple-cache-off runs.",
        "D3 compares Trino's Oracle hop with Hive and Impala reading the lake copy of the customer master.",
        "The Trino coordinator keeps only about 100 queries; capture_query_log.py copies them to an Iceberg table (MERGE on query_id).",
        "The per-user CAI quota (about 13 vCPU) is shared by every project of the user; the REST API deployment did not schedule.",
    ])

    # ---------- 12. appendix
    R.page_break()
    R.h(1, "12. Appendix")
    R.h(2, "Evidence file index")
    idx = [[p.name, f"{p.stat().st_size / 1024:,.1f}"] for p in sorted(EV.iterdir()) if p.is_file()]
    R.table(["File (federation/rfd/evidence/rfd2b/)", "KB"], idx, "directory listing at build time", font=6.5)
    R.h(2, "Sizing change log")
    srows_ = []
    for ln in (RFD / "SIZING.md").read_text().splitlines():
        mm = re.match(r"^\| (\d+) \| ([^|]+)\| ([^|]+)\| ([^|]+)\| ([^|]+)\|", ln)
        if mm:
            srows_.append([mm.group(1), mm.group(2).strip(), mm.group(3).strip()[:40], mm.group(4).strip()[:30], re.sub(r"\*\*", "", mm.group(5).strip())[:60]])
    R.table(["#", "Time (UTC)", "Warehouse / object", "From", "To"], srows_, "federation/rfd/SIZING.md", font=6.5)
    R.h(2, "How to rerun")
    R.mono("\n".join([
        ".venv/bin/python federation/rfd/run_rfd2b.py bench --engines hive impala trino trino_lake trino_mv",
        ".venv/bin/python federation/rfd/run_rfd2b.py mv",
        ".venv/bin/python federation/rfd/rfd2b_checksums.py",
        ".venv/bin/python federation/rfd/capture_query_log.py && .venv/bin/python federation/rfd/d6_per_user.py",
        ".venv/bin/python federation/rfd/governance/masking_test.py before|after",
        ".venv/bin/python federation/rfd/d3_by_user.py",
        ".venv/bin/python dataviz/build_rfd_dashboards.py --verify",
        ".venv/bin/python federation/rfd/api/d7_load.py",
        ".venv/bin/python federation/rfd/report/capture_report_evidence.py samples rbac d7local",
        ".venv/bin/python federation/rfd/report/build_report.py",
    ]), size=7)
    R.h(2, "Clean-up after the PoC")
    cl = []
    for ln in (RFD / "README.md").read_text().split("## Clean-up after the PoC", 1)[1].splitlines():
        mm = re.match(r"^\| (\d+) \| ([^|]+)\| ([^|]+)\|", ln)
        if mm:
            cl.append([mm.group(1), mm.group(2).strip()[:70], mm.group(3).strip().replace("`", "")[:90]])
    R.table(["#", "What", "How"], cl, "federation/rfd/README.md", font=6.5)

    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{NAME}.docx"
    R.doc.save(path)
    return path, R.headings


def to_pdf(docx: Path) -> Path:
    p = subprocess.run(["soffice", "--headless", "--convert-to", "pdf", "--outdir", str(docx.parent), str(docx)],
                       capture_output=True, text=True, timeout=600)
    pdf = docx.with_suffix(".pdf")
    if not pdf.exists():
        raise SystemExit(f"soffice failed: {p.stderr[-400:]}")
    return pdf


def heading_pages(pdf: Path, headings: list[tuple[int, str]]) -> dict[str, int]:
    n = int(re.search(r"Pages:\s+(\d+)", subprocess.run(["pdfinfo", str(pdf)], capture_output=True, text=True).stdout).group(1))
    texts = {i: " ".join(subprocess.run(["pdftotext", "-f", str(i), "-l", str(i), "-layout", str(pdf), "-"],
                                         capture_output=True, text=True).stdout.split()) for i in range(3, n + 1)}
    pages, start = {}, 3
    for _, h in headings:                       # in document order: each heading is on or after the previous one
        hh = " ".join(h.split())
        for i in range(start, n + 1):
            if hh in texts[i]:
                pages[h] = start = i
                break
    return pages


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-pdf", action="store_true")
    a = ap.parse_args()
    docx, heads = build({"__entries__": []})
    if a.no_pdf:
        print(f"wrote {rel(docx)}")
        return 0
    # pass 1 with the contents list but no numbers (same length as pass 2), then the page numbers
    docx, heads = build({"__entries__": heads})
    pages = heading_pages(to_pdf(docx), heads)
    docx, heads = build({"__entries__": heads, **pages})
    pdf = to_pdf(docx)
    print(f"wrote {rel(docx)} and {rel(pdf)}; headings with page numbers: {len(pages)} of {len(heads)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
