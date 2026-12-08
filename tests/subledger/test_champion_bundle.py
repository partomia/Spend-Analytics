"""subledger/champion_bundle.py: a model build's git snapshot leaves out the gitignored file store, so
the registered version's champion goes into the build as files, and only that champion."""

import json

import pytest
from sklearn.linear_model import LogisticRegression

from subledger import champion_bundle


def _champ(run="run-a"):
    m = LogisticRegression().fit([[0.0], [1.0], [2.0], [3.0]], [0, 0, 1, 1])
    return m, {"version": 3, "run_id": run, "threshold": 0.9, "suggest_threshold": 0.5, "feature_hash": "h"}


def test_export_then_load_gives_the_same_model_and_operating_point(tmp_path):
    model, champ = _champ()
    meta = champion_bundle.export("run-a", tmp_path, champion=(model, champ))
    assert set(meta["packages"]) == {"scikit-learn", "numpy", "cloudpickle"}
    got, got_champ = champion_bundle.load(tmp_path)
    assert (got.predict_proba([[1.5]]) == model.predict_proba([[1.5]])).all()
    assert {k: got_champ[k] for k in champ} == champ
    assert json.loads((tmp_path / champion_bundle.META).read_text())["run_id"] == "run-a"


def test_only_the_registered_versions_run_is_exported(tmp_path):
    with pytest.raises(RuntimeError, match="not the registered version's run run-b"):
        champion_bundle.export("run-b", tmp_path, champion=_champ("run-a"))
    with pytest.raises(RuntimeError, match="no champion"):
        champion_bundle.export("run-a", tmp_path, champion=(None, None))
    assert champion_bundle.load(tmp_path) is None


def test_the_bundle_folder_is_in_the_build_snapshot():
    """Not gitignored (a build's snapshot honours .gitignore), and never committed."""
    import subprocess

    from subledger import config
    rel = champion_bundle.DIR.relative_to(config.ROOT)
    probe = f"{rel}/{champion_bundle.MODEL}"
    ignored = subprocess.run(["git", "check-ignore", "-q", probe], cwd=config.ROOT).returncode == 0
    assert not ignored
    tracked = subprocess.run(["git", "ls-files", str(rel)], cwd=config.ROOT, capture_output=True, text=True).stdout
    assert tracked.strip() == ""


def test_the_build_installs_the_versions_the_champion_was_exported_with():
    script = (champion_bundle.DIR.parent / "cdsw-build.sh").read_text()
    assert "champion/champion.json" in script and "['packages']" in script and "$PINS" in script
    assert "set -euo pipefail" in script          # no bundle: the build fails, the last good one serves
