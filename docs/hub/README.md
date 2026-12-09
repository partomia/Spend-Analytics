# Spend Analytics + Sub-ledger Knowledge Hub

A single self-contained HTML page (open docs/hub/index.html in a browser; no server
needed) that explains this repo end to end, beginner to advanced:

- Hub: the big-picture diagram, layer map, glossary, sources.
- Sub-ledger, layer by layer (L1-L13): sources, storage, processing, accounting core,
  reconciliation, data quality, orchestration, ML, MLOps, serving, governance, DevOps,
  and the layers not used (with the trigger that would bring each in).
- Spend Analytics (X1-X3): the upstream product.
- Interview track: the 30-second / 2-minute / 10-minute story, numbers and decisions,
  question banks, mock interviews, checklist.

## Keeping it current

- Numbers come from docs/PROJECT_LOG.md, docs/SUBLEDGER_MODEL.md and
  docs/SUBLEDGER_SIZING.md, each with its date. When a number changes there, update it
  here with a targeted text edit, and note the change in PROJECT_LOG.
- Do not reformat the file; edit text in place.
- Definitions must match docs/SUBLEDGER_MODEL.md (for example "coverage" and the two
  rules metrics: "Ledger lines closed by rules" against "Breaks closed by rules
  (evaluation)").

## Related

- docs/SUBLEDGER_README.md: product overview and how to run it.
- docs/SUBLEDGER_MODEL.md: the model card.
- notebooks/subledger_ml_demo.ipynb: the ML walkthrough with live outputs.
