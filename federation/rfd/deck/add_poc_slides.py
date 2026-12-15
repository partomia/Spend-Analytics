"""Add the PoC performance slides (RFD Phase 1 and Phase 2) to the YES BANK sizing deck.

    python federation/rfd/deck/add_poc_slides.py [<in.pptx> <out.pptx>]

Decks are kept outside the repository, in ~/Downloads/Customers/Yes Bank/PoC Trino/ (DECK_DIR). With no
arguments the input is DECK_DIR/YesBank_Federation_Compute_Sizing_v2_AWS_Cloudera.pptx and the output
DECK_DIR/YesBank_Federation_Compute_Sizing_v2_AWS_Cloudera_with_PoC.pptx (an existing output is not overwritten).

Needs python-pptx. Inserts the slides after the "PERFORMANCE METRICS - FROM POC" divider (slide 18), on the
deck's own content layout, with its table formatting, cards, icons and footnote style. Every figure below
was measured on 2026-12-12 and comes from federation/rfd/logs/phase2_bench_20261212_050227.json (3 rounds),
federation/rfd/evidence/ (validation, DESCRIBE, EXPLAIN / EXPLAIN ANALYZE, ExecSummary, Tez summary) and
the Phase 1 build logs. The deck is otherwise unchanged.
"""

from __future__ import annotations

import copy
import io
import sys
from pathlib import Path

from lxml import etree
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

NAVY, ORANGE, PURPLE, GREY, TINT, PEACH, WHITE = "100045", "FF550C", "5555F9", "5A5F7A", "F0F1F9", "FFF0E8", "FFFFFF"
BODY, SEMI, MONO = "Plus Jakarta Sans", "Plus Jakarta Sans SemiBold", "Courier New"
LAYOUT = "6_Title Only_2_3_1"
TABLE_STYLE = "{5C22544A-7EE6-4342-B048-85BDC9FD1C3A}"
X0, W0 = 0.58, 8.84                                   # the deck's content margin and width


def rgb(h):
    return RGBColor.from_string(h)


class Deck:
    def __init__(self, path):
        self.prs = Presentation(path)
        self.layout = next(l for l in self.prs.slide_layouts if l.name == LAYOUT)
        self.icons = {}
        for s in self.prs.slides:
            for sh in s.shapes:
                if sh.shape_type == 13 and sh.name.startswith("icon "):
                    self.icons.setdefault(sh.name[5:], sh.image.blob)
        self.new = []

    # ------------------------------------------------------------ frame
    def slide(self, title, kicker, basis, notes):
        s = self.prs.slides.add_slide(self.layout)
        for ph in s.placeholders:
            if ph.placeholder_format.idx == 0:
                ph.text_frame.text = title
            elif ph.placeholder_format.idx == 1:
                ph.left, ph.top, ph.width, ph.height = Emu(0), Emu(0), Emu(8083296), Emu(0)
                ph.text_frame.text = kicker
        lead, _, rest = basis.partition(":")
        self.text(s, X0, 4.90, 7.80, 0.26, [[(lead + ":", {"bold": True}), (rest, {})]], 7.5, GREY, name="footnote")
        self.notes(s, notes)
        self.new.append(s)
        return s

    def notes(self, s, text):
        """The template's notes master has no body placeholder: copy one from an existing slide's notes page."""
        ns = s.notes_slide
        if ns.notes_text_frame is None:
            donor = next(sh for sl in self.prs.slides if sl.has_notes_slide and sl not in self.new
                         for sh in sl.notes_slide.placeholders if sh.placeholder_format.type == 2)   # BODY
            el = copy.deepcopy(donor._element)
            for t in el.iter(qn("a:t")):
                t.text = ""
            ns.shapes._spTree.append(el)
        tf = ns.notes_text_frame
        tf.text = text

    # ------------------------------------------------------------ primitives
    def text(self, s, x, y, w, h, runs, size, color=NAVY, font=BODY, bold=False, align=PP_ALIGN.LEFT,
             anchor=MSO_ANCHOR.TOP, name=None, spacing=0):
        """runs: a string, or a list of paragraphs, each a string or a list of (text, {color, bold, font})."""
        tb = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
        if name:
            tb.name = name
        tf = tb.text_frame
        tf.word_wrap = True
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = anchor
        paras = runs if isinstance(runs, list) else [runs]
        for i, para in enumerate(paras):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.alignment = align
            if spacing:
                p.space_after = Pt(spacing)
            for t, o in ([(para, {})] if isinstance(para, str) else para):
                r = p.add_run()
                r.text = t
                r.font.size = Pt(o.get("size", size))
                b = o.get("bold", bold)
                r.font.name = o.get("font", SEMI if b else font)
                r.font.bold = b
                r.font.color.rgb = rgb(o.get("color", color))
        return tb

    def card(self, s, x, y, w, h, fill=TINT):
        sh = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
        sh.adjustments[0] = 0.064
        sh.fill.solid()
        sh.fill.fore_color.rgb = rgb(fill)
        sh.line.fill.background()
        sh.shadow.inherit = False
        sh.text_frame.text = ""
        return sh

    def stat(self, s, x, y, w, big, label, sub, color=NAVY, h=1.05, big_size=22):
        self.card(s, x, y, w, h)
        self.text(s, x + 0.13, y + 0.10, w - 0.26, 0.40, big, big_size, color, SEMI, bold=True)
        self.text(s, x + 0.13, y + 0.50, w - 0.26, 0.22, label, 9, NAVY, SEMI, bold=True)
        self.text(s, x + 0.13, y + 0.71, w - 0.26, h - 0.76, sub, 7.5, GREY)

    def icon_line(self, s, y, icon, runs, color=NAVY, h=0.42, size=9):
        if icon in self.icons:
            s.shapes.add_picture(io.BytesIO(self.icons[icon]), Inches(X0), Inches(y), Inches(0.36), Inches(0.36))
        if isinstance(runs, str):
            cut = min([i for i in (runs.find(": "), runs.find(". ")) if i > 0] or [len(runs)]) + 1
            runs = [[(runs[:cut], {"bold": True}), (runs[cut:], {})]]
        else:
            runs = [[(t, {"bold": True, **o}) if k == 0 else (t, o) for k, (t, o) in enumerate(para)] for para in runs]
        self.text(s, X0 + 0.50, y, W0 - 0.50, h, runs, size, color, BODY)

    def code(self, s, x, y, w, h, title, body, size=6.5):
        self.card(s, x, y, w, h, NAVY)
        self.text(s, x + 0.14, y + 0.09, w - 0.28, 0.2, title, 7.5, "FFB38F", SEMI, bold=True)
        self.text(s, x + 0.14, y + 0.31, w - 0.28, h - 0.38, body.split("\n"), size, "E8EAF8", MONO)

    def table(self, s, x, y, colw, rows, highlight=(), align=None, size=8, row_h=0.25, bold_first_col=False):
        """rows[0] is the header. align: per column 'l' or 'r'. highlight: body row indexes (1-based) in peach."""
        n, m = len(rows), len(colw)
        gf = s.shapes.add_table(n, m, Inches(x), Inches(y), Inches(sum(colw)), Inches(row_h * n))
        tbl = gf.table
        tblPr = tbl._tbl.tblPr
        for c in list(tblPr):
            tblPr.remove(c)
        sid = etree.SubElement(tblPr, qn("a:tableStyleId"))
        sid.text = TABLE_STYLE
        tblPr.set("firstRow", "1")
        tblPr.set("bandRow", "0")
        for j, w in enumerate(colw):
            tbl.columns[j].width = Inches(w)
        align = align or ["l"] * m
        for i, row in enumerate(rows):
            tbl.rows[i].height = Inches(row_h)
            for j in range(m):
                cell = tbl.cell(i, j)
                cell.margin_left = cell.margin_right = Emu(54864)
                cell.margin_top = cell.margin_bottom = Emu(22860)
                cell.vertical_anchor = MSO_ANCHOR.MIDDLE
                fill = NAVY if i == 0 else (PEACH if i in highlight else (WHITE if i % 2 else TINT))
                cell.fill.solid()
                cell.fill.fore_color.rgb = rgb(fill)
                tf = cell.text_frame
                tf.word_wrap = True
                val = row[j] if j < len(row) else ""
                parts = val if isinstance(val, list) else [(str(val), {})]
                p = tf.paragraphs[0]
                p.alignment = PP_ALIGN.RIGHT if align[j] == "r" else PP_ALIGN.LEFT
                for t, o in parts:
                    r = p.add_run()
                    r.text = t
                    head = i == 0 or i in highlight or (bold_first_col and j == 0)
                    r.font.size = Pt(o.get("size", size))
                    r.font.bold = o.get("bold", head)
                    r.font.name = SEMI if r.font.bold else BODY
                    r.font.color.rgb = rgb(o.get("color", WHITE if i == 0 else NAVY))
        return tbl

    # ------------------------------------------------------------ finish
    def move_after(self, index):
        """Move the new slides to sit after slide number `index` (1-based)."""
        lst = self.prs.slides._sldIdLst
        ids = list(lst)
        new_ids = ids[-len(self.new):]
        for el in new_ids:
            lst.remove(el)
        for k, el in enumerate(new_ids):
            lst.insert(index + k, el)


# ====================================================================== content

def build(d: Deck):
    # 1 ---------------------------------------------------------------- environment
    s = d.slide("PoC environment: what ran where",
                "Cloudera Data Warehouse on AWS (federal-cdp-env, ap-south-1), read from the CDP API on 2026-12-12",
                "Basis: cdp dw list-vws / describe-vw; Trino system.runtime.nodes; Impala query profile; Ranger REST API (cm_trino, cm_hive, cm_tag); Atlas search.",
                "Sizes are read from the CDP API, not from the console. Hive and Trino both have 2 r5d.4xlarge workers, so their comparison is like for like (A15). "
                "Impala's VW is far larger (50 nodes; the UC3 query ran on one 10-executor group), so its ratio is not like for like. "
                "Ranger: cm_trino holds only the 13 default access policies; masking comes from 26 tag-based policies in cm_tag, 7 of which have Trino conditions. "
                "Every mask that matches the PoC user is MASK_NONE, so all measured results are unmasked and comparable across engines.")
    d.table(s, X0, 1.15, [1.75, 2.55, 2.55, 1.99], [
        ["Component", "Software", "Compute", "Role in the PoC"],
        ["Trino VW  federal-trino-1", "Trino 481 (Cloudera 2026.0.24)", "1 coordinator + 2 workers, r5d.4xlarge (16 vCPU, 128 GiB)", "UC2 federation; UC3 Step B"],
        ["Hive VW  federal-hive-1", "Hive 3.1 on Tez with LLAP", "2 x r5d.4xlarge (32 vCPU)", "UC3 Step A (baseline)"],
        ["Impala VW  federal-impala-1", "Impala 4.5", "50 x r5d.4xlarge; the query ran on 10 executors", "UC3 Step A (second baseline)"],
        ["Database Catalog", "Hive Metastore, federal-aw-dl-default", "shared services", "one table definition for Hive, Impala and Trino"],
        ["Source B  Oracle", "Oracle AI Database 26ai Free (23.26)", "Docker on EC2, 2 vCPU / 7.6 GB, shared", "customer master (UC2, UC3 dims)"],
        ["Source C  MySQL", "MySQL 8.4", "same EC2 host, 1.5 GB buffer pool", "CRM interactions (UC2 four-source)"],
        ["SDX Data Lake", "federal-aw-dl, Light Duty: Ranger, Atlas", "data lake nodes", "access policies, masking, lineage"],
    ], size=7.5, bold_first_col=True)
    d.icon_line(s, 3.30, "lock", [[("Governance in place. ", {"color": ORANGE}),
                                   ("cm_trino has the 13 default access policies; 26 tag-based masking policies in cm_tag (7 with Trino conditions) are linked to cm_trino and cm_hive. "
                                    "The PoC user's masks are all MASK_NONE, so every result here is unmasked and engines can be compared.", {})]], h=0.55, size=8)
    d.icon_line(s, 3.95, "dataCatalog", [[("Catalog. ", {"color": ORANGE}),
                                          ("Atlas registered 4 of the 5 new tables in rsingh_spend_anl_fed through the metastore hook (not the Iceberg copy). "
                                           "None of the Spend columns carries a classification yet: UC6 needs tags on email and credit_card.", {})]], h=0.55, size=8)

    # 2 ---------------------------------------------------------------- Phase 1 summary
    s = d.slide("Phase 1: four sources built for UC1 to UC3",
                "Synthetic Indian retail bank data, loaded and measured on 2026-12-12",
                "Basis: federation/rfd/phase1_spend.py, phase1_sources.py and their logs; Iceberg $snapshots; Oracle dba_segments; df on the EC2 host.",
                "Source A is 32 copies of silver.spend_event (32,515,538 rows, 2025-04-01 to 2026-12-10), so it compresses to 12.6 bytes per row; "
                "real 1B-row data would be several times larger on storage. The CTAS ran through Trino in four batches of 8 copies; no batch came near the 60-minute limit.")
    w = (W0 - 3 * 0.15) / 4
    for i, (big, lab, sub, col) in enumerate([
        ("1.04 B", "Source A: Hive Parquet", "1,040,497,216 rows, 21 partitions, 211 files, 13.11 GB. CTAS 3.0 min in 4 batches (5.4-6.4 M rows/s)", ORANGE),
        ("1.04 B", "Lakehouse: Iceberg copy", "Same rows, 995 files, 18.89 GB (Parquet, Snappy, format v2). 5.5 min (3.1-3.3 M rows/s)", PURPLE),
        ("196,932", "Source B: Oracle", "FED_DEMO.CUSTOMER_PROFILE with email and credit_card. sqlldr direct path 7.8 s; 41.9 MB", NAVY),
        ("300,000", "Source C: MySQL", "fed_demo.crm_interactions with free-text notes. 20,517 rows/s; indexes 4.0 s; 75.5 MB", NAVY)]):
        d.stat(s, X0 + i * (w + 0.15), 1.15, w, big, lab, sub, col, h=1.30)
    d.icon_line(s, 2.70, "storage", "Data story: card and UPI spend over 21 months, 15 categories (UNMAPPED where no merchant key, 29% of rows) and 5 zones mapped from the event state. "
                "No state in the data is in the North-East, so that zone is empty.", h=0.5, size=8.5)
    d.icon_line(s, 3.30, "database", "Headroom after the loads: Oracle user data 8.32 GB of the 11.5 GB rule (12 GB Free cap); EC2 root disk 27.9% free against the 15% floor.", h=0.42, size=8.5)
    d.icon_line(s, 3.80, "exclamation", [[("Read with care: ", {"color": ORANGE}),
                                          ("the 32 copies are identical apart from event_id and copy_no, so storage per row (12.6 B) is optimistic and per-customer totals are 32x the source.", {})]],
                h=0.5, size=8.5)

    # 3 ---------------------------------------------------------------- Source A DDL
    s = d.slide("Source A: one table definition, read by every engine",
                "SHOW CREATE TABLE through Trino; partition and file statistics from Impala SHOW TABLE STATS",
                "Basis: evidence/trino_show_create.txt, impala_table_stats.txt, hive_describe_formatted.txt; logs/phase1_hive.log, phase1_iceberg.log.",
                "The Hive table and the Iceberg copy are registered in the same metastore, so Hive, Impala and both Trino catalogs read one definition. "
                "Impala reports 12.21 GiB (= 13.11 GB). Impala's Total #Rows is -1 because no statistics were computed: nothing was tuned for the benchmark.")
    d.code(s, X0, 1.12, 3.55, 3.62, "SHOW CREATE TABLE hive.rsingh_spend_anl_fed.spend_event_1b",
           "CREATE TABLE hive.rsingh_spend_anl_fed\n  .spend_event_1b (\n   event_id varchar,\n   cif varchar,\n   account_id varchar,\n"
           "   txn_date date,\n   amount double,\n   channel varchar,\n   merchant_key varchar,\n   category varchar,\n   event_state varchar,\n"
           "   event_city varchar,\n   event_city_tier integer,\n   zone varchar(10),\n   copy_no bigint,\n   txn_month varchar )\n"
           "WITH ( format = 'PARQUET',\n       partitioned_by = ARRAY['txn_month'] )\n\n"
           "-- Iceberg copy: same columns, WITH\n   format_version = 2, compression_codec\n   = 'SNAPPY', partitioning = ['txn_month']")
    d.table(s, 4.30, 1.12, [2.10, 1.02, 1.00, 1.00], [
        ["Build step (Trino CTAS / INSERT)", "Rows", "Hive min", "Iceberg min"],
        ["Batch 1: copy_no 0-7 (CREATE TABLE AS)", "260,124,304", "0.8", "1.4"],
        ["Batch 2: copy_no 8-15 (INSERT)", "260,124,304", "0.7", "1.4"],
        ["Batch 3: copy_no 16-23 (INSERT)", "260,124,304", "0.7", "1.4"],
        ["Batch 4: copy_no 24-31 (INSERT)", "260,124,304", "0.8", "1.3"],
        ["Total", "1,040,497,216", "3.0", "5.5"],
    ], highlight=(5,), align=["l", "r", "r", "r"], size=7.5)
    d.table(s, 4.30, 2.82, [1.62, 1.75, 1.75], [
        ["Storage", "Hive Parquet", "Iceberg copy"],
        ["Partitions (txn_month)", "21", "21"],
        ["Files", "211 (8-11 per month)", "995"],
        ["Size on S3", "13.11 GB", "18.89 GB"],
        ["Bytes per row", "12.6", "18.2"],
        ["Rows per month", "25.9 M - 55.4 M", "same"],
    ], align=["l", "r", "r"], size=7.5)

    # 4 ---------------------------------------------------------------- Sources B and C DDL
    s = d.slide("Sources B and C: the live relational systems",
                "DESC and SHOW CREATE TABLE run natively in each container, as the application users FED_DEMO and fed_demo",
                "Basis: evidence/oracle_native.txt, mysql_native.txt; validation checks D1-D8 and E1-E7.",
                "The customer master is generated deterministically from silver.customer (a hash of the CIF), so a rerun gives the same rows; the validation regenerated all 196,932 rows and found no difference. "
                "Card numbers are on the test BIN 400000xx and pass Luhn; they are synthetic and never printed. The CRM notes are templated complaints, neutral notes and compliments, so sentiment varies for UC5.")
    d.code(s, X0, 1.12, 4.30, 2.62, "Oracle: DESC FED_DEMO.CUSTOMER_PROFILE",
           "CIF                  NOT NULL VARCHAR2(20)\nFULL_NAME                     VARCHAR2(80)\nSEGMENT                       VARCHAR2(20)\n"
           "HOME_STATE                    VARCHAR2(40)\nHOME_CITY                     VARCHAR2(60)\nCITY_TIER                     NUMBER(2)\n"
           "ZONE                          VARCHAR2(12)\nCOUNTRY_OF_RESIDENCE          VARCHAR2(2)\nEMAIL                         VARCHAR2(120)\n"
           "CREDIT_CARD                   VARCHAR2(16)\nSUPPORT_TIER                  VARCHAR2(12)\nAGE_BAND / INCOME_BAND        VARCHAR2(20)\n"
           "ONBOARDED_ON                  DATE\n-- PK_CUSTOMER_PROFILE (CIF); IX_CP_COUNTRY", size=6.5)
    d.code(s, X0 + 4.45, 1.12, 4.39, 2.62, "MySQL: SHOW CREATE TABLE crm_interactions",
           "CREATE TABLE `crm_interactions` (\n  `interaction_id` varchar(12) NOT NULL,\n  `cif` varchar(20) NOT NULL,\n  `ts` datetime NOT NULL,\n"
           "  `channel` varchar(10) NOT NULL,\n  `topic` varchar(20) NOT NULL,\n  `note` varchar(300) NOT NULL,\n  `resolved` tinyint(1) NOT NULL,\n"
           "  PRIMARY KEY (`interaction_id`),\n  KEY `ix_crm_cif` (`cif`),\n  KEY `ix_crm_ts` (`ts`)\n) ENGINE=InnoDB", size=6.5)
    d.table(s, X0, 3.88, [2.10, 3.37, 3.37], [
        ["", "Oracle CUSTOMER_PROFILE", "MySQL crm_interactions"],
        ["Rows / size", "196,932 rows; 41.9 MB with indexes; stats gathered", "300,000 rows; 75.5 MB (.ibd)"],
        ["Content rules checked", "country IN unless NRI (US 1,707 rows); test BIN + Luhn; example.com", "4 channels, 5 topics; 89,319 unresolved; every cif in the master"],
    ], size=7.5, bold_first_col=True, row_h=0.27)

    # 5 ---------------------------------------------------------------- validation
    s = d.slide("Validation: 57 checks, all pass",
                "Every table checked against its source; every UC2 and UC3 result recomputed independently from the 32.5 M-row source",
                "Basis: federation/rfd/validate.py p1 and p2; evidence/validation_phase1.md (40 checks), validation_phase2.md (17 checks).",
                "The Phase 2 recomputation does not use the 1B-row table or the lake dimensions: it aggregates silver.spend_event x 32 with silver.customer, the category map and a separately written zone mapping, "
                "then computes the window functions in Python. Every engine's 6,300 UC3 rows match it; the largest relative difference in a sum is 1.1e-13 (floating-point order).")
    d.table(s, X0, 1.12, [1.35, 0.75, 5.89, 0.85], [
        ["Area", "Checks", "What was compared", "Result"],
        ["Source A (Hive)", "A1-A17", "32 x source rows and amount, per copy and per month; event_id unique; category, zone and fields equal the source row by row (copy 0, 32.5 M rows); 21 partitions", "17 / 17"],
        ["Iceberg copy", "B1-B4", "per month equal to Hive; snapshot total-records 1,040,497,216; row-level EXCEPT empty", "4 / 4"],
        ["Direct engines", "C1-C4", "Hive VW and Impala VW each count 1,040,497,216 rows in both tables", "4 / 4"],
        ["Oracle (Source B)", "D1-D8", "all 196,932 rows equal the deterministic generator; Luhn, test BIN, email domain, NRI rule; primary key; user data 8.32 GB", "8 / 8"],
        ["MySQL (Source C)", "E1-E7", "all 300,000 rows equal the seeded generator; every cif in the Oracle master (federated anti-join); indexes; 75.5 MB; disk 27.9% free", "7 / 7"],
        ["UC2", "W1, U1-U5", "90-day window (2026-09-12..12-10); two- and four-source results equal the recompute; open tickets counted natively in MySQL", "6 / 6"],
        ["UC3", "V1, V x 4", "all 6,300 rows from Hive, Impala, Trino-Hive and Trino-Iceberg: sums, avg, rank, 3-month moving average, zone total", "5 / 5"],
        ["Repeatability", "R x 6", "3 rounds of every query on every engine returned identical results", "6 / 6"],
        ["Total", "", "", "57 / 57"],
    ], highlight=(9,), align=["l", "l", "l", "r"], size=7.5, row_h=0.31, bold_first_col=True)

    # 6 ---------------------------------------------------------------- UC2
    s = d.slide("UC2: one statement joins Hive with Oracle in 4.3 s",
                "WITH subqueries, a rolling 90-day window, zone and category filters, CASE tiering, GROUP BY; median of 3 runs",
                "Basis: federation/rfd/uc2_federated.sql; logs/phase2_bench_20261212_050227.json; evidence/trino_explain_analyze_uc2_two_source.txt.",
                "Physical input is 2.51 GB because Trino inlines CTEs: spend_90d is used twice and each use has its own max(txn_date) scan, so the fact table is scanned four times. "
                "Each filtered scan reads only 188.9 M of 1.04 B rows thanks to the runtime filter on txn_date. Materialising spend_90d would roughly halve the input; it was not changed, because tuning is out of scope.")
    d.code(s, X0, 1.12, 4.20, 3.62, "uc2_federated.sql, uc2_two_source (abridged)",
           "WITH bounds AS (SELECT max(txn_date) AS max_d\n    FROM hive.rsingh_spend_anl_fed.spend_event_1b),\n"
           "spend_90d AS (\n  SELECT s.cif, s.zone, s.category,\n         sum(s.amount) AS spend_90d, count(*) AS txn_90d\n"
           "  FROM hive.rsingh_spend_anl_fed.spend_event_1b s\n  CROSS JOIN bounds b\n  WHERE s.txn_date > b.max_d - INTERVAL '90' DAY\n"
           "    AND s.zone = 'South'\n    AND s.category IN ('GROCERY','DINING','TRAVEL',\n                       'ELECTRONICS','APPAREL')\n"
           "  GROUP BY 1, 2, 3),\ntiered AS (SELECT cif, CASE\n    WHEN sum(spend_90d) >= 5000000 THEN 'PLATINUM'\n"
           "    WHEN sum(spend_90d) >= 1500000 THEN 'GOLD'\n    ELSE 'SILVER' END AS tier\n  FROM spend_90d GROUP BY cif)\n"
           "SELECT s.zone, s.category, p.segment, t.tier,\n  count(DISTINCT s.cif), sum(s.txn_90d), ...\nFROM spend_90d s JOIN tiered t ON t.cif = s.cif\n"
           "JOIN oracle.fed_demo.customer_profile p\n  ON p.cif = s.cif\nGROUP BY 1, 2, 3, 4", size=6)
    w = (W0 - 4.35 - 0.15) / 2
    x1 = X0 + 4.35
    d.stat(s, x1, 1.12, w, "4.3 s", "Wall time, median", "4.0-4.3 s over 3 runs; 60 rows", ORANGE, h=0.95)
    d.stat(s, x1 + w + 0.15, 1.12, w, "2.51 GB", "Physical input", "2.46 B rows read across 4 scans", PURPLE, h=0.95)
    d.stat(s, x1, 2.20, w, "82.8 s", "CPU time, median", "about 19 vCPU busy on average", NAVY, h=0.95)
    d.stat(s, x1 + w + 0.15, 2.20, w, "0.87 GB", "Peak user memory", "0.78-0.97 GB over 3 runs", NAVY, h=0.95)
    d.text(s, x1, 3.30, 4.49, 1.45, [
        [("What EXPLAIN ANALYZE shows", {"color": ORANGE, "font": SEMI, "bold": True})],
        "Runtime filter on txn_date: each filtered scan read 188.9 M of 1.04 B rows (778 MB); Parquet row groups outside the window are skipped.",
        "Oracle receives a 2-column projection (CIF, SEGMENT): 196,932 rows in 0.3 s of CPU; the join runs in Trino.",
        "spend_90d is used twice, so Trino plans it twice: 2 filtered scans plus 2 max(txn_date) scans (420 MB each)."],
        7.5, NAVY, BODY, spacing=3)

    # 7 ---------------------------------------------------------------- UC2 four-source
    s = d.slide("UC2 variant: four sources in one query, 3.2 s",
                "Hive spend + Oracle customer master + Iceberg gold personas + MySQL CRM tickets; median of 3 runs",
                "Basis: uc2_federated.sql (uc2_four_source); evidence/trino_explain_uc2_four_source.txt and trino_explain_analyze_uc2_four_source.txt.",
                "Each connector does what it can: Hive skips row groups with the runtime filter, Oracle and MySQL get column projections and simple predicates, Iceberg gets a runtime filter on run_date. "
                "The 90-day ts window on MySQL is applied in Trino because its bound comes from a subquery. The result: 88 rows, for example GOLD / AFFLUENT / Tier-1 traveller: 1,419 customers, 113 with open tickets.")
    d.table(s, X0, 1.12, [1.20, 2.15, 3.15, 1.34, 1.00], [
        ["Source", "Table", "Pushed down by Trino (EXPLAIN)", "Rows into Trino", "Physical input"],
        ["Hive (A)", "spend_event_1b", "zone and category filter; runtime filter on txn_date", "188.9 M of 1.04 B", "778 MB"],
        ["Hive (A)", "spend_event_1b, max(txn_date)", "one column; scanned twice (bounds used twice)", "2 x 1.04 B", "2 x 420 MB"],
        ["Oracle (B)", "fed_demo.customer_profile", "2 of 14 columns (CIF, SEGMENT); no filter", "196,932", "4.5 MB"],
        ["Iceberg", "gold.customer_persona", "runtime filter run_date = latest (2026-12-06)", "196,186", "7.2 MB"],
        ["MySQL (C)", "fed_demo.crm_interactions", "resolved = 0 pushed; ts window applied in Trino", "89,319", "2.0 MB"],
    ], align=["l", "l", "l", "r", "r"], size=7.5, row_h=0.28, bold_first_col=True)
    w = (W0 - 4 * 0.15) / 5
    for i, (big, lab, sub, col) in enumerate([("3.2 s", "Wall, median", "3.1-3.4 s", ORANGE), ("88", "Result rows", "tier x segment x persona", NAVY),
                                              ("1.77 GB", "Physical input", "2.28 B rows", PURPLE), ("54.6 s", "CPU, median", "52.8-55.4 s", NAVY),
                                              ("0.19 GB", "Peak memory", "0.15-0.47 GB", NAVY)]):
        d.stat(s, X0 + i * (w + 0.15), 3.00, w, big, lab, sub, col, h=0.95, big_size=18)
    d.icon_line(s, 4.15, "connect", "Every row of both UC2 results equals an independent recomputation from the source (checks U1-U5), including the open-ticket counts taken natively from MySQL.", h=0.5, size=8)

    # 8 ---------------------------------------------------------------- UC3 comparison
    s = d.slide("UC3: the same SQL on three engines",
                "Sums, averages, 4-way join, RANK, 3-month moving average over 1,040,497,216 rows; 3 rounds per engine",
                "Basis: uc3_heavy.sql; logs/phase2_bench_20261212_050227.json and phase2_uc3_*.json; Trino query info API, Impala profile, Hive Tez summary.",
                "Hive's first run read 4.43 GB from S3 in 84.3 s. Its three repeat runs read 0 bytes from S3 and 0 from the LLAP cache counters, yet processed the same 1.04 B rows in 69-72 s, "
                "so they were served by a cache on the Hive VW not shown in those counters: the fair comparison is warm against warm. "
                "Impala used 5.5x less CPU than Trino on this query, and ran on 5x the vCPU. The 10x target is not reached: Trino is 1.59x faster than Hive warm (6.3x short of 10x).")
    cd = CategoryChartData()
    cd.categories = ["Hive VW, first run", "Hive VW, warm", "Trino, Iceberg copy", "Trino, Hive Parquet", "Impala VW (10 executors)"]
    cd.add_series("Wall seconds", (84.3, 71.4, 46.9, 44.8, 19.5))
    gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(X0), Inches(1.10), Inches(3.55), Inches(2.40), cd)
    ch = gf.chart
    ch.has_legend = False
    ch.has_title = True
    ch.chart_title.text_frame.text = "Wall time, seconds (median of 3; Hive first run)"
    tp = ch.chart_title.text_frame.paragraphs[0]
    tp.runs[0].font.size, tp.runs[0].font.bold, tp.runs[0].font.name = Pt(8), True, SEMI
    tp.runs[0].font.color.rgb = rgb(NAVY)
    plot = ch.plots[0]
    plot.gap_width = 45
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format, dl.number_format_is_linked = '0.0', False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size, dl.font.name = Pt(7.5), BODY
    dl.font.color.rgb = rgb(NAVY)
    for k, col in enumerate([GREY, NAVY, PURPLE, ORANGE, "9A9CC9"]):
        pt = plot.series[0].points[k]
        pt.format.fill.solid()
        pt.format.fill.fore_color.rgb = rgb(col)
    ca, va = ch.category_axis, ch.value_axis
    ca.reverse_order = True
    ca.tick_labels.font.size, ca.tick_labels.font.name = Pt(7), BODY
    ca.tick_labels.font.color.rgb = rgb(NAVY)
    ca.format.line.color.rgb = rgb("C9CBE0")
    va.visible = False
    va.has_major_gridlines = False
    va.maximum_scale = 100
    d.table(s, X0 + 3.70, 1.10, [1.38, 1.10, 0.62, 0.55, 0.55, 0.52, 0.42], [
        ["Engine", "Wall s, median (range)", "S3 read GB", "CPU s", "Peak GB", "vs Hive warm", "vs first"],
        ["Hive VW, 2 nodes", "71.4 (71.0-72.0)", "0 (4.43 first)", "1,286", "n/a", "1.00x", "-"],
        ["Impala, 10 executors", "19.5 (19.4-19.5)", "4.73", "235", "6.72 *", "3.67x", "4.32x"],
        ["Trino, Hive Parquet", "44.8 (44.4-45.8)", "4.78", "1,304", "1.77", "1.59x", "1.88x"],
        ["Trino, Iceberg copy", "46.9 (46.5-47.2)", "8.42", "1,381", "1.32", "1.52x", "1.80x"],
    ], highlight=(3,), align=["l", "r", "r", "r", "r", "r", "r"], size=7, row_h=0.30, bold_first_col=True)
    d.text(s, X0 + 3.70, 2.65, 5.14, 0.3, "* sum of per-node peaks over 10 executors; Trino's peak is cluster-wide. Hive reports no per-query peak memory.", 6.5, GREY)
    d.icon_line(s, 3.62, "optimize", [[("10x is not reached. ", {"color": ORANGE}),
                                       ("Trino on the same 2 x r5d.4xlarge as Hive: 1.59x (warm) and 1.88x (Hive first run), 6.3x and 5.3x short. Nothing was tuned.", {})]], h=0.42, size=8)
    d.icon_line(s, 4.12, "server", [[("Compute is not equal for Impala. ", {"color": ORANGE}),
                                     ("Its 3.67x came from 160 vCPU against 32, with 5.5x less CPU time than Trino. Trino's warm runs gained nothing: the query is CPU-bound.", {})]], h=0.42, size=8)

    # 9 ---------------------------------------------------------------- UC3 plans
    s = d.slide("UC3: where the time goes, from each engine's plan",
                "All three choose the same shape: scan, three broadcast joins, two-phase aggregation, then the window functions on 6,300 rows",
                "Basis: evidence/trino_explain_analyze_uc3.txt, impala_exec_summary_uc3.txt, hive_tez_summary_uc3.txt (and the EXPLAIN files).",
                "Trino: of 21.7 CPU-minutes in the source stage, the three joins take 12.9 (59%), the partial aggregation 6.7 (31%) and the scan 1.3 (6%); the S3 read took 4.8 s. "
                "That is why the warm (cached) run was no faster, and why more workers, not more cache, would cut the runtime. "
                "Impala: the ExecSummary shows the same operators per instance on 10 hosts. Hive: Map 1 does the scan, map joins and partial aggregation in one vertex (65.5 s).")
    cw = (W0 - 2 * 0.15) / 3
    cols = [
        ("Trino 481  (EXPLAIN ANALYZE)", ORANGE, [
            ["Operator", "CPU", "Share"],
            ["Scan spend_event_1b", "1.3 min", "6%"],
            ["Join customer_dim (196,932)", "4.7 min", "22%"],
            ["Join zone_dim (32)", "4.4 min", "20%"],
            ["Join category_map (21,551)", "3.8 min", "18%"],
            ["Partial aggregate", "6.7 min", "31%"],
            ["Source stage total", "21.7 min", "2 tasks"]],
         "Broadcast (REPLICATED) joins with dynamic filters on cif and event_state; peak memory 1.62 GB; S3 read 4.45 GB in 4.8 s."),
        ("Impala 4.5  (ExecSummary)", PURPLE, [
            ["Operator", "Avg time", "Hosts"],
            ["00 SCAN S3 spend_event_1b", "0.44 s", "10"],
            ["04 HASH JOIN customer_dim", "3.64 s", "10"],
            ["05 HASH JOIN zone_dim", "2.51 s", "10"],
            ["06 HASH JOIN category_map", "3.73 s", "10"],
            ["07 AGGREGATE streaming", "6.69 s", "10"],
            ["Wall (median of 3)", "19.5 s", "10"]],
         "All joins BROADCAST; 235 CPU s in all; the scan node peaks at 525 MB per host; the final aggregate and windows take milliseconds."),
        ("Hive 3.1 on Tez / LLAP  (vertices)", NAVY, [
            ["Vertex", "Duration", "Rows in"],
            ["Map 1: scan + map joins + partial agg", "65.5 s", "1.04 B"],
            ["Maps 7-9: dims", "< 0.1 s", "218 K"],
            ["Reducer 2: final aggregate", "13.8 s", "30,016"],
            ["Reducers 3-5: windows", "2.6 s", "6,300"],
            ["Reducer 6: sort", "0.1 s", "6,300"],
            ["Run DAG", "69.8 s", "2 nodes"]],
         "Vectorised LLAP execution; Map 1 dominates. EXECUTOR_CPU_NS gives 1,286 CPU s (median)."),
    ]
    for i, (head, col, rows, note) in enumerate(cols):
        x = X0 + i * (cw + 0.15)
        d.text(s, x, 1.12, cw, 0.24, head, 9, col, SEMI, bold=True)
        d.table(s, x, 1.40, [cw - 1.25, 0.70, 0.55], rows, highlight=(6,), align=["l", "r", "r"], size=7, row_h=0.27)
        d.text(s, x, 3.42, cw, 0.80, note, 7.5, GREY)
    d.icon_line(s, 4.25, "exclamation", "Same plan, different efficiency: per row, Impala spends 0.23 us of CPU, Trino 1.25 us, Hive 1.24 us. The ratio between engines is a CPU-efficiency and parallelism result, not an I/O one.",
                h=0.5, size=8)

    # 10 --------------------------------------------------------------- Step D
    s = d.slide("Step D: memory and CPU per query and per user",
                "From Trino's query info API (/v1/query/<id>) and system.runtime.queries; 3 runs of each query",
                "Basis: logs/phase2_bench_20261212_050227.json (stepd); run_uc2_uc3.py stepd.",
                "Per-query CPU, peak user memory and physical input come from the coordinator's query info API. The per-user summary uses system.runtime.queries, "
                "which holds what the coordinator still retains (about the last 100 queries), so it covers 22:45 to 23:32 UTC, not the whole day. "
                "A full per-user history needs Ranger audit or the query event log (UC8). The 6 failed queries are development errors earlier in the session (a type mismatch, a wrong catalog).")
    d.table(s, X0, 1.12, [2.30, 1.70, 1.10, 1.94, 1.80], [
        ["Query (Trino)", "Elapsed s, median (range)", "CPU s, median", "Peak user memory GB (range)", "Physical input GB"],
        ["UC3 on Hive Parquet", "44.2 (43.9-45.2)", "1,304", "1.77 (1.69-3.36)", "4.78"],
        ["UC3 on the Iceberg copy", "46.5 (46.0-46.8)", "1,381", "1.32 (1.31-2.47)", "8.42"],
        ["UC2 two-source", "4.1 (3.8-4.1)", "82.8", "0.87 (0.78-0.97)", "2.51"],
        ["UC2 four-source", "3.0 (2.9-3.2)", "54.6", "0.19 (0.15-0.47)", "1.77"],
    ], align=["l", "r", "r", "r", "r"], size=7.5, row_h=0.28, bold_first_col=True)
    d.table(s, X0, 2.75, [1.30, 1.25, 1.30, 1.45, 1.70, 1.84], [
        ["User", "Queries retained", "Finished / failed", "Wall s (sum)", "CPU s (sum)", "Largest peak memory"],
        ["rsingh", "101", "94 / 6 (1 running)", "989", "23,402", "7.46 GB"],
    ], align=["l", "r", "r", "r", "r", "r"], size=7.5, row_h=0.28, bold_first_col=True)
    d.icon_line(s, 3.55, "chart", "Memory is small for every query: the largest UC3 peak is 3.4 GB against the 64 GB per-node figure used for sizing (Step 3). "
                "Elapsed time in Trino is 0.2-0.6 s below the client wall time (result transfer).", h=0.5, size=8)
    d.icon_line(s, 4.15, "workloads", "Per-user and per-group limits (UC8) would be set with Trino resource groups; checking whether this CDW version allows them is part of the paused Phase 5.", h=0.5, size=8)

    # 11 --------------------------------------------------------------- sizing check
    s = d.slide("What the PoC says about the sizing assumptions",
                "Measured on 2 Trino workers; each row replaces or tests an A-item from slides 6 to 12",
                "Basis: slides 6-12 of this deck; the measurements on the previous slides. The 3-worker figure is a linear extrapolation, not a measurement.",
                "Throughput: 1,040,497,216 rows / 1,304 CPU s = 0.80 M rows per CPU-second for Trino on this query (Impala 4.43 M). Utilisation: 1,304 CPU s / 44.8 s = 29 of 32 worker vCPU busy (91%). "
                "At that rate, 30 s needs 1,304 / 30 / 0.91 = 48 vCPU, which is 3 r5d.4xlarge workers, the count the deck recommends; this assumes linear scaling, which a 3-worker run should confirm. "
                "Memory is far below Step 3 because the aggregation has 6,300 groups and the dimension tables broadcast at under 10 MB: no window buffer over raw rows is needed.")
    d.table(s, X0, 1.12, [1.75, 1.60, 2.95, 2.54], [
        ["Assumption", "Deck value", "Measured in the PoC", "Reading"],
        ["A5 throughput", "1.5 M rows/s per vCPU", "Trino 0.80 M rows per CPU-second; Impala 4.43 M", "Trino at about half the planning figure"],
        ["A6 / Step 2 runtime", "30 s on 2 workers", "44.8 s on 2 workers; 29 of 32 vCPU busy", "30 s needs about 48 vCPU = 3 workers"],
        ["A8 scanned per run", "11-15 GB (base)", "4.78 GB (Hive Parquet); 8.42 GB (Iceberg)", "lower: 6 of 14 columns; copies compress"],
        ["Step 3 peak memory", "49 GB (base)", "1.3-3.4 GB (Trino); 6.7 GB summed on Impala", "far lower: 6,300 groups, tiny dims"],
        ["A15 equal compute", "Step A = Trino workers", "Hive 2 x r5d.4xlarge = Trino; Impala 10 of 50 nodes", "Trino vs Hive is the fair ratio"],
        ["D5 10x", "target", "1.59x vs Hive warm; 1.88x vs first run", "not reached; CPU-bound (joins 59%)"],
        ["UC2 federation", "join build 3 GB (Step 3)", "0.87 GB peak; Oracle 196,932 rows in 0.3 s CPU", "federation cost is small"],
    ], highlight=(6,), align=["l", "l", "l", "l"], size=7.5, row_h=0.31, bold_first_col=True)
    d.icon_line(s, 3.75, "optimize", [[("Next measurement: ", {"color": ORANGE}),
                                       ("rerun UC3 on a 3-worker Trino VW (the deck's size) to confirm the extrapolated 30 s, and on customer-like data (wider rows, no copies).", {})]],
                h=0.5, size=8.5)


DECK_DIR = Path("~/Downloads/Customers/Yes Bank/PoC Trino").expanduser()
DECK_IN = DECK_DIR / "YesBank_Federation_Compute_Sizing_v2_AWS_Cloudera.pptx"
DECK_OUT = DECK_DIR / "YesBank_Federation_Compute_Sizing_v2_AWS_Cloudera_with_PoC.pptx"


def main(argv):
    if len(argv) >= 3:
        src, out = argv[1], argv[2]
    else:
        src, out = DECK_IN, DECK_OUT
        if not src.exists():
            raise SystemExit(f"input deck not found: {src}")
        if out.exists():
            raise SystemExit(f"output exists, not overwriting: {out}")
    d = Deck(src)
    n_before = len(d.prs.slides)
    divider = next(i for i, s in enumerate(d.prs.slides, 1)
                   if any(sh.has_text_frame and "PERFORMANCE" in sh.text_frame.text for sh in s.shapes))
    build(d)
    d.move_after(divider)
    d.prs.save(out)
    print(f"{n_before} slides -> {len(d.prs.slides)}; {len(d.new)} new slides after slide {divider}; saved {out}")


if __name__ == "__main__":
    main(sys.argv)
