"""
Neutral names for the published report and its exports (neutral_names.json): every string that goes into the
DOCX / PDF, a chart, the CSV or the XLSX passes through N(). The repository and the evidence keep the real names.

  .venv/bin/python federation/rfd/report/neutral.py check     # grep the built outputs; exit 1 on any hit
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import zipfile
from functools import lru_cache
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


@lru_cache(maxsize=1)
def _rules():
    d = json.loads((HERE / "neutral_names.json").read_text())
    return d["literal"], [(re.compile(p), r) for p, r in d["regex"]]


def N(s):
    """The neutral form of a string (anything else is returned unchanged)."""
    if not isinstance(s, str):
        return s
    lit, rx = _rules()
    for p, r in rx[:1]:          # paths -> file name first, so the names inside them are mapped too
        s = p.sub(r, s)
    for a, b in lit:
        s = s.replace(a, b)
    for p, r in rx[1:]:
        s = p.sub(r, s)
    return s


# ------------------------------------------------------------------ the mandatory final check

def _env(key: str) -> str | None:
    for ln in (ROOT / ".env").read_text().splitlines():
        if ln.startswith(key + "="):
            return ln.split("=", 1)[1].strip().strip('"')
    return None


def _qid_suffixes() -> set[str]:
    out = set()
    for f in (ROOT / "federation/rfd/evidence/rfd2b").glob("*.json"):
        out |= set(re.findall(r"\d{8}_\d{6}_\d{5}_([a-z0-9]{5})\b", f.read_text(errors="ignore")))
    return out


def texts(outdir: Path) -> dict[str, str]:
    name = "RFD_Federation_Benchmark_Report"
    t = {"pdf": subprocess.run(["pdftotext", str(outdir / f"{name}.pdf"), "-"], capture_output=True, text=True).stdout}
    with zipfile.ZipFile(outdir / f"{name}.docx") as z:   # every XML part: body, footers, properties
        t["docx"] = " ".join(re.sub(r"<[^>]+>", " ", z.read(n).decode("utf-8", "ignore"))
                             for n in z.namelist() if n.endswith((".xml", ".rels")))
    t["csv"] = (outdir / "RFD_Before_After_Tuning.csv").read_text()
    from openpyxl import load_workbook
    wb = load_workbook(outdir / "RFD_Before_After_Tuning.xlsx")
    t["xlsx"] = " ".join([ws.title for ws in wb.worksheets] +
                         [str(c.value) for ws in wb.worksheets for row in ws.iter_rows() for c in row if c.value is not None])
    return t


def check(outdir: Path) -> dict:
    pats = {"rsingh": re.compile("rsingh", re.I), "federal": re.compile("federal", re.I), "env-": re.compile("env-", re.I),
            "1795": re.compile("1795"), "partomia": re.compile("partomia", re.I), "github": re.compile("github", re.I),
            "IP address": re.compile(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b"),
            "Trino query id (any suffix)": re.compile(r"\d{8}_\d{6}_\d{5}_[a-z0-9]{5}\b")}
    host = _env("FED_EC2_HOST")
    if host:
        pats["EC2 hostname"] = re.compile(re.escape(host), re.I)
    sfx = _qid_suffixes()
    if sfx:
        pats[f"this cluster's query-id suffixes ({len(sfx)})"] = re.compile(r"_(?:" + "|".join(map(re.escape, sorted(sfx))) + r")\b")
    res = {}
    for src, txt in texts(outdir).items():
        for k, p in pats.items():
            hits = p.findall(txt)
            res.setdefault(k, {})[src] = len(hits)
            if hits:
                res.setdefault("_examples", []).append(f"{src}/{k}: " + ", ".join(sorted({h if isinstance(h, str) else h[0] for h in hits})[:5]))
    return res


def check_texts(named: dict[str, str]) -> dict:
    """The same patterns as check(), on any texts (for other studies that reuse these neutral names)."""
    saved = texts
    try:
        globals()["texts"] = lambda _outdir: named
        return check(ROOT)
    finally:
        globals()["texts"] = saved


def file_text(p: Path) -> str:
    if p.suffix == ".pdf":
        return subprocess.run(["pdftotext", str(p), "-"], capture_output=True, text=True).stdout
    if p.suffix == ".docx":
        with zipfile.ZipFile(p) as z:
            return " ".join(re.sub(r"<[^>]+>", " ", z.read(n).decode("utf-8", "ignore")) for n in z.namelist() if n.endswith((".xml", ".rels")))
    return p.read_text(errors="ignore")


def _print(r) -> bool:
    ok = all(v == 0 for k, d in r.items() if not k.startswith("_") for v in d.values())
    for k, d in r.items():
        if not k.startswith("_"):
            print(f"{k:42} " + "  ".join(f"{s}={n}" for s, n in d.items()))
    for e in r.get("_examples", []):
        if "EC2 hostname" not in e:
            print("  hit:", e)
    print("RESULT:", "PASS (zero hits)" if ok else "FAIL")
    return ok


if __name__ == "__main__" and sys.argv[1:2] == ["check-files"]:
    #   neutral.py check-files <file> ...   the same check on the given files (md, json, pdf, docx, ...)
    sys.exit(0 if _print(check_texts({Path(p).name: file_text(Path(p)) for p in sys.argv[2:]})) else 1)

if __name__ == "__main__" and sys.argv[1:] == ["check"]:
    r = check(ROOT / "docs/reports")
    ok = all(v == 0 for k, d in r.items() if not k.startswith("_") for v in d.values())
    for k, d in r.items():
        if not k.startswith("_"):
            print(f"{k:42} " + "  ".join(f"{s}={n}" for s, n in d.items()))
    for e in r.get("_examples", []):
        if "EC2 hostname" not in e:
            print("  hit:", e)
    print("RESULT:", "PASS (zero hits)" if ok else "FAIL")
    sys.exit(0 if ok else 1)
