"""The champion as plain files a model build takes along (Phase 5b step 3).

CAI builds a model from a git snapshot of the project that honours .gitignore, and the champion's
file store (mlruns/subledger) is ignored, so a replica would start without it. subl-deploy-scorer
(ci/deploy_subl_scorer.py, in a CAI engine) exports the registered version's champion to DIR just
before it creates the build: DIR is not ignored and is never committed (it exists only in the CAI
project's clone, which subl-sync-code resets with git reset --hard, leaving untracked files alone).
The replica (cai/subledger/model/predict.py) loads the champion from DIR. The bundle carries the training
engine's package versions (the run's param "packages", R46), never the exporting engine's.
"""
from __future__ import annotations

import json
import pickle
from pathlib import Path

from subledger import config

DIR = config.ROOT / "cai" / "subledger" / "model" / "champion"
MODEL, META = "model.pkl", "champion.json"


def export(local_run_id: str, folder: Path = DIR, champion=None, serving_as_of=None) -> dict:
    """The file-store champion (or champion=(model, champ), tests) into folder, if it is the run
    local_run_id names (the registered version's); RuntimeError otherwise. serving_as_of (R48): the as_of
    the replica serves until its first refresh."""
    if champion is None:
        from subledger import tracking
        champion = tracking.load_champion() if tracking.enabled() else (None, None)
    model, champ = champion
    if model is None:
        raise RuntimeError("no champion in the project's file store: nothing to export")
    if champ.get("run_id") != local_run_id:
        raise RuntimeError(f"the file-store champion is run {champ.get('run_id')}, not the registered "
                           f"version's run {local_run_id}: not exported")
    if not champ.get("packages"):
        raise RuntimeError(f"champion run {local_run_id} records no training packages (R46: trained before "
                           "tracking logged them): retrain, then register the new version")
    import cloudpickle
    folder.mkdir(parents=True, exist_ok=True)
    tmp = folder / f".{MODEL}.tmp"
    with open(tmp, "wb") as fh:
        cloudpickle.dump(model, fh)
    tmp.replace(folder / MODEL)
    # the training engine's versions (R46): cdsw-build.sh installs those the runtime lacks, under its constraints
    meta = {**champ, "packages": dict(champ["packages"]),
            "serving_as_of": str(serving_as_of) if serving_as_of else None}
    (folder / META).write_text(json.dumps(meta, indent=2, default=str))
    return meta


def load(folder: Path = DIR):
    """(model, champ) from folder, or None when nothing was exported there. RuntimeError, before unpickling,
    when the champion was trained on another numpy major version than this engine's (R46)."""
    if not (folder / MODEL).is_file() or not (folder / META).is_file():
        return None
    champ = json.loads((folder / META).read_text())
    from ci.runtime_constraints import check_numpy_major
    check_numpy_major(champ.get("packages"))
    try:
        import cloudpickle as loader
    except ImportError:
        loader = pickle
    with open(folder / MODEL, "rb") as fh:
        model = loader.load(fh)
    return model, champ
