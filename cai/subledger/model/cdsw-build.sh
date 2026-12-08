#!/bin/bash
# subledger-scorer build step (ci/deploy_subl_scorer.py: build_script_path). The build's git snapshot honours
# .gitignore, so neither /home/cdsw/.local nor mlruns/ is in it: pip installs what the scorer imports, and
# the champion comes as cai/subledger/model/champion/ (subledger/champion_bundle.py), unpickled with the
# scikit-learn, numpy and cloudpickle versions it was exported with. No torch or sentence-transformers.
set -euo pipefail
META="$(dirname "$0")/champion/champion.json"
PINS=$(python3 -c "import json, sys; p = json.load(open(sys.argv[1]))['packages']; print(' '.join(f'{k}=={v}' for k, v in p.items()))" "$META")
pip3 install -q "pandas[pyarrow]>=2.2,<3" pyyaml impyla requests $PINS
