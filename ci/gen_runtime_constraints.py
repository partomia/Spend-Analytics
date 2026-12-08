#!/usr/bin/env python3
"""
Generates ci/cai_runtime_constraints.txt (R46) from the CAI runtime image itself, and ci/subledger_resolved.txt:
what pip would install into that runtime for requirements-subledger.txt under those constraints.

  1. pip freeze of the runtime's system site (user site off): every package the runtime ships, pinned.
  2. In the same image, as the project's user would (pip install --user), a dry-run resolution of
     requirements-subledger.txt with -c the constraints: the packages pip would add. None of them may be a
     runtime package (tests/test_runtime_constraints.py), and the header records the digests of both inputs,
     so the test notices when either changed without a new resolution.
  3. That resolution installed in the image, and every module of the added packages imported under the
     runtime's numpy, plus a parquet round trip; a failure writes no ci/subledger_resolved.txt.

Needs Docker (the image is public, linux/amd64). Never edit the outputs by hand: rerun this.

  python ci/gen_runtime_constraints.py [--image IMAGE]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ci.cai_jobs import RUNTIME  # noqa: E402

CONSTRAINTS = ROOT / "ci" / "cai_runtime_constraints.txt"
RESOLVED = ROOT / "ci" / "subledger_resolved.txt"
REQUIREMENTS = ROOT / "requirements-subledger.txt"


def digest(*paths: Path) -> str:
    h = hashlib.sha256()
    for p in paths:
        h.update(p.read_bytes())
    return h.hexdigest()[:16]


def docker(image: str, script: str, mounts: dict[Path, str] | None = None) -> str:
    vol = [a for host, inside in (mounts or {}).items() for a in ("-v", f"{host}:{inside}:ro")]
    return subprocess.run(["docker", "run", "--rm", "--platform", "linux/amd64", "--entrypoint", "bash", *vol, image,
                           "-c", script], check=True, capture_output=True, text=True).stdout


def freeze(image: str) -> list[str]:
    out = docker(image, "PYTHONNOUSERSITE=1 python3 -m pip list --format=freeze --disable-pip-version-check")
    return sorted((ln for ln in out.splitlines() if "==" in ln), key=lambda s: s.lower())


def resolve(image: str) -> list[dict]:
    out = docker(image, "python3 -m pip install --user --dry-run --quiet --report - --disable-pip-version-check "
                        "-c /in/constraints.txt -r /in/requirements.txt",
                 {CONSTRAINTS: "/in/constraints.txt", REQUIREMENTS: "/in/requirements.txt"})
    report = json.loads(out[out.index("{"):])
    return [{"name": i["metadata"]["name"], "version": i["metadata"]["version"]} for i in report.get("install", [])]


IMPORT_CHECK = r"""
import importlib, importlib.metadata as md, json, os, sys
adds = {n.lower().replace("_", "-") for n in json.loads(os.environ["ADDS"])}
mods = sorted(m for m, ds in md.packages_distributions().items()
              if not m.startswith("_") and any(d.lower().replace("_", "-") in adds for d in ds))
bad = []
for m in mods:
    try:
        importlib.import_module(m)
    except Exception as e:
        bad.append(f"{m}: {type(e).__name__}: {e}")
try:
    import pandas as pd
    pd.DataFrame({"a": [1]}).to_parquet("/tmp/check.parquet"); pd.read_parquet("/tmp/check.parquet")
except Exception as e:
    bad.append(f"pandas parquet: {type(e).__name__}: {e}")
import numpy
print(json.dumps({"numpy": numpy.__version__, "modules": mods, "failed": bad}))
"""


def import_check(image: str, adds: list[dict]) -> dict:
    """The resolution installed as the project would, then every module of the added packages imported under the
    runtime's numpy, and a parquet round trip: pip's resolution misses an undeclared import-time requirement
    (pyarrow 26 needs numpy >= 2 and does not say so)."""
    names = json.dumps([a["name"] for a in adds])
    out = docker(image, "python3 -m pip install --user -q --root-user-action=ignore --disable-pip-version-check "
                        "-c /in/constraints.txt -r /in/requirements.txt >/dev/null && "
                        f"ADDS='{names}' python3 - <<'EOF'\n{IMPORT_CHECK}\nEOF",
                 {CONSTRAINTS: "/in/constraints.txt", REQUIREMENTS: "/in/requirements.txt"})
    return json.loads(out.strip().splitlines()[-1])


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--image", default=RUNTIME)
    args = p.parse_args(argv)
    image_id = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", args.image],
                              check=True, capture_output=True, text=True).stdout.strip()
    today = f"{datetime.now(timezone.utc):%Y-%m-%d}"
    lines = freeze(args.image)
    CONSTRAINTS.write_text(f"# CAI runtime {args.image}\n# image {image_id}, pip freeze of its system site, {today}\n"
                           f"# generated by ci/gen_runtime_constraints.py (R46): do not edit\n" + "\n".join(lines) + "\n")
    adds = resolve(args.image)
    check = import_check(args.image, adds)
    if check["failed"]:
        print(f"import check under numpy {check['numpy']} FAILED, {RESOLVED.name} not written:", *check["failed"],
              sep="\n  ")
        return 1
    print(f"import check under numpy {check['numpy']}: {len(check['modules'])} modules and a parquet round trip ok")
    RESOLVED.write_text(f"# pip install --user -c ci/cai_runtime_constraints.txt -r requirements-subledger.txt in\n"
                        f"# {args.image}, {today}: the packages pip adds\n"
                        f"# inputs {digest(CONSTRAINTS, REQUIREMENTS)}\n"
                        f"# generated by ci/gen_runtime_constraints.py (R46): do not edit\n"
                        + "".join(f"{a['name']}=={a['version']}\n" for a in sorted(adds, key=lambda a: a["name"].lower())))
    print(f"{CONSTRAINTS.relative_to(ROOT)}: {len(lines)} runtime packages")
    print(f"{RESOLVED.relative_to(ROOT)}: {len(adds)} added: {', '.join(a['name'] + '==' + a['version'] for a in adds)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
