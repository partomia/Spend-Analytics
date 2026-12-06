"""Ground rule 6: the answer keys (subl_ref.break_truth, subl_ref.anomaly_truth) never become
features. Only the generators that write them and the evaluation code that scores against them
may name them. Feature, training, scoring and recon modules may neither name them nor import
(directly or through other repo modules) a module that reads them.

The scan covers whole source trees, so a new module is checked the day it is added; a planted
violation proves the checker catches one.
"""

import ast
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
    mods = set()
    for node in ast.walk(ast.parse(path.read_text())):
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


def test_no_feature_or_training_module_reads_the_answer_keys():
    assert violations(ROOT) == []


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
