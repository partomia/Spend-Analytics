#!/usr/bin/env python3
"""
R46: in the rsingh-subledger CAI project the runtime's own packages are never upgraded or shadowed.
ci/cai_runtime_constraints.txt is the pip freeze of the CAI runtime (ci/gen_runtime_constraints.py, never
edited by hand). Every pip install in the project runs under it (PIP_CONSTRAINT in the project environment,
and -c in cai/jobs/sync_code.py and cai/subledger/model/cdsw-build.sh), so only packages the runtime lacks
are installed (scikit-learn, scipy, pyarrow, ...), at versions that resolve against the runtime's.

A copy of a runtime package in the user site (~/.local) shadows the runtime's one: clean() uninstalls such
copies; verify() lists every runtime package whose importable version is not the runtime's. A champion is
trained and served on the same numpy major version (a pickle does not load across them: numpy 2 writes
numpy._core, which numpy 1 lacks); check_numpy_major() refuses a mismatch.

Standard library only: cai/jobs/sync_code.py is shared with Spend's project.

  python -m ci.runtime_constraints verify    # exit 1, listing what differs from the runtime
  python -m ci.runtime_constraints clean     # uninstall user-site copies of runtime packages
  python -m ci.runtime_constraints pins META # a champion bundle's training pins for what the runtime lacks
"""
from __future__ import annotations

import re
import site
import subprocess
import sys
from importlib import metadata
from pathlib import Path

CONSTRAINTS = Path(__file__).resolve().parent / "cai_runtime_constraints.txt"
# what the sub-ledger trains with and unpickles with: recorded with every champion
TRAINING_PACKAGES = ("numpy", "pandas", "scikit-learn", "scipy", "cloudpickle", "joblib", "threadpoolctl", "pyarrow")


def norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def read(path: Path = CONSTRAINTS) -> dict[str, str]:
    """{normalised name: version} of the name==version lines."""
    out = {}
    for line in Path(path).read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if "==" in line:
            name, ver = line.split("==", 1)
            out[norm(name.split("[", 1)[0])] = ver.strip()
    return out


def installed(names=TRAINING_PACKAGES) -> dict[str, str]:
    """The importable version of each name (the first on sys.path: a user-site copy wins); absent ones left out."""
    out = {}
    for n in names:
        try:
            out[n] = metadata.version(n)
        except metadata.PackageNotFoundError:
            pass
    return out


def changed(have: dict[str, str], pins: dict[str, str]) -> dict[str, tuple[str, str]]:
    """{name: (have, runtime)} for the runtime packages whose version differs."""
    return {n: (v, pins[norm(n)]) for n, v in have.items() if norm(n) in pins and pins[norm(n)] != v}


def user_site_dists(folder: str | Path | None = None) -> dict[str, str]:
    """{normalised name: version} of the *.dist-info in the user site."""
    root = Path(folder or site.getusersitepackages())
    out = {}
    for d in root.glob("*.dist-info") if root.is_dir() else []:
        name, _, ver = d.name[: -len(".dist-info")].rpartition("-")
        out[norm(name)] = ver
    return out


def shadowing(user: dict[str, str], pins: dict[str, str]) -> dict[str, tuple[str, str]]:
    """{name: (user-site version, runtime version)} of the user-site copies of runtime packages."""
    return {n: (v, pins[n]) for n, v in sorted(user.items()) if n in pins}


def verify(pins: dict[str, str] | None = None) -> list[str]:
    """What breaks R46 here: every runtime package whose importable version is not the runtime's."""
    pins = read() if pins is None else pins
    have = {}
    for dist in metadata.distributions():
        name = dist.metadata.get("Name")
        if name and norm(name) in pins and norm(name) not in have:
            have[norm(name)] = metadata.version(name)
    return [f"{n} {v} != runtime {r}" for n, (v, r) in sorted(changed(have, pins).items())]


def clean(pins: dict[str, str] | None = None, folder: str | Path | None = None, run=subprocess.check_call) -> list[str]:
    """Uninstall the user-site copies of runtime packages; their names."""
    pins = read() if pins is None else pins
    names = sorted(shadowing(user_site_dists(folder), pins))
    if names:
        run([sys.executable, "-m", "pip", "uninstall", "-y", "-q", *names])
    return names


def check_numpy_major(recorded: dict | None, serving: str | None = None) -> None:
    """RuntimeError when the champion's recorded numpy major version is not this engine's."""
    trained = (recorded or {}).get("numpy")
    if not trained:
        return
    serving = serving or metadata.version("numpy")
    if trained.split(".")[0] != serving.split(".")[0]:
        raise RuntimeError(f"the champion was trained with numpy {trained}, this engine has numpy {serving}: a "
                           f"pickle does not load across numpy major versions (R46). Retrain under "
                           f"ci/cai_runtime_constraints.txt, or serve where numpy {trained.split('.')[0]}.x is installed")


def build_pins(packages: dict[str, str], pins: dict[str, str]) -> list[str]:
    """name==version of the champion's training packages the runtime lacks (the runtime's own are pinned by the
    constraints). RuntimeError when the champion was trained on another version of a runtime package."""
    clash = {n: (v, pins[norm(n)]) for n, v in packages.items() if norm(n) in pins and pins[norm(n)] != v}
    if clash:
        raise RuntimeError("the champion was trained on other versions of runtime packages (R46): "
                           + ", ".join(f"{n} {v} != runtime {r}" for n, (v, r) in sorted(clash.items())))
    return [f"{n}=={v}" for n, v in sorted(packages.items()) if norm(n) not in pins]


def main(argv=None) -> int:
    args = argv or sys.argv[1:] or ["verify"]
    cmd = args[0]
    if cmd == "pins":
        import json
        print(" ".join(build_pins(json.loads(Path(args[1]).read_text())["packages"], read())))
        return 0
    if cmd == "clean":
        names = clean()
        print(f"removed from the user site: {', '.join(names) or 'nothing'}")
        return 0
    problems = verify()
    for p in problems:
        print(f"R46: {p}")
    print(f"runtime packages: {'unchanged' if not problems else f'{len(problems)} changed'}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
