#!/bin/bash
# subledger-scorer build step (ci/deploy_subl_scorer.py: build_script_path). The build's git snapshot honours
# .gitignore, so neither /home/cdsw/.local nor mlruns/ is in it: the champion comes as
# cai/subledger/model/champion/ (subledger/champion_bundle.py) with the training engine's package versions.
# R46: the runtime's packages are never upgraded: pip runs under ci/cai_runtime_constraints.txt, installs only
# what the runtime lacks (requirements-subledger.txt, at the champion's training versions), and the build fails
# if any runtime package then has another version, or if the champion was trained on other runtime versions.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
cd "$ROOT"
META="cai/subledger/model/champion/champion.json"
PINS=$(python3 -m ci.runtime_constraints pins "$META")
pip3 install -q -c ci/cai_runtime_constraints.txt -r requirements-subledger.txt $PINS
python3 -m ci.runtime_constraints verify
