#!/bin/bash
# subledger-scorer build step (ci/deploy_subl_scorer.py: build_script_path). The project's /home/cdsw/.local
# already holds what subl-sync-code installed, so the champion unpickles with the scikit-learn it was
# trained with; pip only adds what is missing. No torch or sentence-transformers (Spend's cdsw-build.sh).
pip3 install -q "pandas[pyarrow]>=2.2,<3" numpy scikit-learn pyyaml impyla requests
# jobs get mlflow from CAI's mlflow-cml-plugin, a model replica may not: the scorer reads the champion
# from the project's file store with it
python3 -c "import mlflow" 2>/dev/null || pip3 install -q "mlflow>=2.16,<4"
