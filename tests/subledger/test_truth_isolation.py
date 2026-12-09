"""Ground rule 6: the answer keys (subl_ref.break_truth, subl_ref.anomaly_truth) never become
features. Only the generators that write them and the evaluation code that scores against them
may name them. Feature, training, scoring and recon modules may neither name them nor import
(directly or through other repo modules) a module that reads them.

The scan covers whole source trees, so a new module is checked the day it is added; a planted
violation proves the checker catches one.

Notebooks (notebooks/*.ipynb) are scanned cell by cell: only the code cells of a section whose
heading says "evaluation only" may name an answer key or import, directly or through other repo
modules, a module that reads one.
"""

import ast
import json
import re
from pathlib import Path

from subledger import schema
from tests.conftest import ROOT

TREES = ["subledger", "cde", "cai", "app", "ci", "scripts", "sql", "spend"]
MARKERS = (*schema.TRUTH_TABLES, "TRUTH_TABLES")
DEFINES = "subledger/schema.py"                      # names them, reads nothing
READERS = {
    "subledger/evaluation.py",
    "subledger/evaluation_pd.py",                    # R44: the pandas gate's answer key, through SQL
    "cde/jobs/subledger/generate_settlement.py",     # writes break_truth
    "cde/jobs/subledger/generate_legs.py",           # writes anomaly_truth
    "cde/jobs/subledger/generate_ops_actions.py",    # writes ops_resolution from break_truth (R19)
    "cai/subledger/jobs/evaluate_models.py",
    "scripts/subl_r2_oos.py",                        # R41 out-of-sample check: scores R2 against break_truth
}
NOTEBOOKS = "notebooks"
EVALUATION_ONLY = "evaluation only"
SUBLEDGER_TREES = ("subledger/", "cde/jobs/subledger/", "cai/subledger/", "app/subledger/")
FEATURE_PARTS = ("feature", "train", "model", "scor", "predict", "match", "recon", "anomal", "forecast", "triage")


def _files(root: Path) -> dict[str, Path]:
    out = {}
    for tree in TREES:
        for p in (root / tree).rglob("*") if (root / tree).is_dir() else []:
            if p.suffix in (".py", ".sql") and "__pycache__" not in p.parts:
                out[p.relative_to(root).as_posix()] = p
    return out


def _repo_imports(path: Path, root: Path) -> set[str]:
    return _imports_in(path.read_text(), root)


def _imports_in(source: str, root: Path) -> set[str]:
    mods = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            mods |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            mods |= {node.module} | {f"{node.module}.{a.name}" for a in node.names}
    return {m for m in mods if (root / Path(*m.split("."))).with_suffix(".py").exists()}


def _is_feature_module(rel: str) -> bool:
    return rel.endswith(".py") and rel.startswith(SUBLEDGER_TREES) and rel not in READERS and any(
        part in rel for part in FEATURE_PARTS)


def violations(root: Path) -> list[str]:
    files = _files(root)
    named = {rel for rel, p in files.items() if any(m in p.read_text(errors="ignore") for m in MARKERS)}
    out = [f"{rel} names an answer key" for rel in sorted(named - READERS - {DEFINES})]
    readers = {rel.removesuffix(".py").replace("/", ".") for rel in READERS}
    for rel in sorted(r for r in files if _is_feature_module(r)):
        seen, stack = set(), [files[rel]]
        while stack:
            for mod in _repo_imports(stack.pop(), root):
                if mod in readers:
                    out.append(f"{rel} imports {mod}, which reads an answer key")
                elif mod not in seen:
                    seen.add(mod)
                    stack.append((root / Path(*mod.split("."))).with_suffix(".py"))
    return out


def _reader_reached(mods: set[str], root: Path, readers: set[str]) -> str | None:
    seen, stack = set(), list(mods)
    while stack:
        mod = stack.pop()
        if mod in readers:
            return mod
        if mod not in seen:
            seen.add(mod)
            stack.extend(_repo_imports((root / Path(*mod.split("."))).with_suffix(".py"), root))
    return None


def _sections(nb: Path):
    """(cell index, section heading, code) of each code cell, the heading being the last level 1-2
    markdown heading above it."""
    heading = ""
    for i, cell in enumerate(json.loads(nb.read_text())["cells"]):
        src = "".join(cell["source"]) if isinstance(cell["source"], list) else cell["source"]
        if cell["cell_type"] == "markdown":
            m = re.search(r"^(#{1,2}) .+$", src, re.M)
            heading = m.group(0) if m else heading
        elif cell["cell_type"] == "code":
            # IPython magics and shell lines are not Python
            yield i, heading, "\n".join(x for x in src.splitlines() if not x.lstrip().startswith(("%", "!")))


def notebook_violations(root: Path) -> list[str]:
    readers = {rel.removesuffix(".py").replace("/", ".") for rel in READERS}
    out = []
    for nb in sorted((root / NOTEBOOKS).glob("*.ipynb")):
        rel = nb.relative_to(root).as_posix()
        for i, heading, code in _sections(nb):
            if EVALUATION_ONLY in heading.lower():
                continue
            if any(m in code for m in MARKERS):
                out.append(f"{rel} cell {i} names an answer key")
            reached = _reader_reached(_imports_in(code, root), root, readers)
            if reached:
                out.append(f"{rel} cell {i} imports {reached}, which reads an answer key")
    return out


def test_no_feature_or_training_module_reads_the_answer_keys():
    assert violations(ROOT) == []


def test_no_notebook_cell_outside_evaluation_reads_the_answer_keys():
    assert notebook_violations(ROOT) == []
    demo = ROOT / NOTEBOOKS / "subledger_ml_demo.ipynb"
    headings = {h for _, h, _ in _sections(demo)}
    assert [h for h in headings if EVALUATION_ONLY in h.lower()] == [
        next(h for h in headings if h.startswith("## 7."))]
    # the evaluation section is the one that reads the answer key, so the scan is not vacuous
    assert any("evaluation_pd" in code for _, h, code in _sections(demo) if EVALUATION_ONLY in h.lower())


def test_notebook_checker_catches_planted_violations(tmp_path):
    def write(rel, text):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)

    def cell(kind, text):
        return {"cell_type": kind, "metadata": {}, "source": text.splitlines(keepends=True),
                **({"outputs": [], "execution_count": None} if kind == "code" else {})}

    write("subledger/__init__.py", "")
    write("subledger/evaluation_pd.py", "Q = 'SELECT * FROM subl_ref.break_truth'\n")
    write("subledger/helpers.py", "from subledger.evaluation_pd import Q\n")
    write("subledger/features.py", "X = 1\n")
    cells = [cell("markdown", "# Demo\n"), cell("code", "%matplotlib inline\nfrom subledger import features\n"),
             cell("markdown", "## 1. Data\n"), cell("code", "q = 'SELECT * FROM anomaly_truth'\n"),
             cell("markdown", "## 2. Training\n"), cell("code", "from subledger import evaluation_pd\n"),
             cell("markdown", "## 3. Helpers\n"), cell("code", "import subledger.helpers\n"),
             cell("markdown", "## 7. Gate (evaluation only)\n"),
             cell("code", "from subledger import evaluation_pd\nq = 'break_truth'\n"),
             cell("markdown", "### 7b. a sub-heading keeps the section\n"), cell("code", "import subledger.helpers\n"),
             cell("markdown", "## 8. Scoring\n"), cell("code", "from subledger.evaluation_pd import Q\n")]
    write("notebooks/demo.ipynb", json.dumps({"cells": cells, "metadata": {}, "nbformat": 4, "nbformat_minor": 5}))
    assert notebook_violations(tmp_path) == [
        "notebooks/demo.ipynb cell 3 names an answer key",
        "notebooks/demo.ipynb cell 5 imports subledger.evaluation_pd, which reads an answer key",
        "notebooks/demo.ipynb cell 7 imports subledger.evaluation_pd, which reads an answer key",
        "notebooks/demo.ipynb cell 13 imports subledger.evaluation_pd, which reads an answer key",
    ]


def test_the_answer_keys_are_the_two_ref_truth_tables():
    assert schema.TRUTH_TABLES == ("break_truth", "anomaly_truth")
    assert "ops_resolution" not in schema.TRUTH_TABLES          # the labels (R20)
    assert all(schema.LAYER[t] == "ref" for t in schema.TRUTH_TABLES)


def test_checker_catches_planted_violations(tmp_path):
    def write(rel, text):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)

    write("subledger/__init__.py", "")
    write("subledger/schema.py", "TRUTH_TABLES = ('break_truth', 'anomaly_truth')\n")
    write("subledger/evaluation.py", "Q = 'SELECT * FROM subl_ref.break_truth'\n")
    write("subledger/helpers.py", "from subledger.evaluation import Q\n")
    write("subledger/features.py", "from subledger import helpers\n")
    write("subledger/posting.py", "import subledger.schema\n")
    write("cai/subledger/jobs/train_models.py", "def load(s):\n    return s.read('anomaly_truth')\n")
    write("cai/subledger/jobs/feature_engineering.py", "from subledger.schema import TRUTH_TABLES\n")
    write("cai/subledger/jobs/train_labels.py", "def load(s):\n    return s.read('ops_resolution')\n")
    got = violations(tmp_path)
    assert "cai/subledger/jobs/train_models.py names an answer key" in got
    assert "cai/subledger/jobs/feature_engineering.py names an answer key" in got
    assert "subledger/features.py imports subledger.evaluation, which reads an answer key" in got
    assert not [v for v in got if v.startswith(("subledger/posting.py", "cai/subledger/jobs/train_labels.py", "subledger/evaluation.py",
                                                "subledger/schema.py", "subledger/helpers.py"))]
