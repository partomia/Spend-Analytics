"""The match model's gate (R24, Decision 45), on the test window, in spend.gate's PASS / FAIL form.

  precision     model matches vs the answer key >= gate.auto_match_precision_min, with the
                Wilson 95% lower bound and the false-match count shown
  combined      rules + model matches of the window vs the answer key >= gate.combined_precision_min
  automation    the share of the team's manual confirmations the model made first, and the median
                days to close it saved: both > 0
  positives     the test window holds >= gate.min_test_positives ops-confirmed pairs (else it was
                widened as far as it goes: a FAIL)
  feature_hash  the run's feature definition equals the code's
Reported, not gated: candidate coverage (the ceiling), recall per break type and file, the
ops-label precision on validation and test, and triage macro F1 (R26: below
gate.triage_macro_f1_min a separate classifier is due, not a FAIL).

A KPI that could not be measured fails its check. A FAIL keeps the previous champion; the
thresholds are not loosened.
"""

from __future__ import annotations

from spend.gate import _fmt


def evaluate(kpis: dict, cfg: dict, code_hash: str | None = None) -> tuple[bool, list[str]]:
    checks = []
    p, lb, n, false = (kpis.get(k) for k in ("model_precision", "model_precision_wilson_lb", "model_matches",
                                              "model_false_matches"))
    floor = float(cfg["auto_match_precision_min"])
    checks.append((p is not None and p >= floor,
                   f"model precision vs truth {_fmt(p)} >= {floor} (Wilson 95% lower bound {_fmt(lb)}, "
                   f"{false} false of {n})"))
    c, cfloor = kpis.get("combined_precision"), float(cfg["combined_precision_min"])
    checks.append((c is not None and c >= cfloor, f"combined rules + model precision {_fmt(c)} >= {cfloor}"))
    a = kpis.get("automation_share")
    checks.append((a is not None and a > 0, f"automation share {_fmt(a)} > 0 "
                                            f"({kpis.get('automated_confirmations')} of "
                                            f"{kpis.get('manual_confirmations')} manual confirmations first)"))
    d = kpis.get("median_days_saved")
    checks.append((d is not None and d > 0, f"median days to close saved {_fmt(d)} > 0"))
    tp, need = kpis.get("test_positives"), int(cfg["min_test_positives"])
    checks.append((tp is not None and tp >= need, f"test positives {tp} >= {need}"
                                                  + (" (window widened)" if kpis.get("window_widened") else "")))
    if code_hash is not None:
        fh = kpis.get("feature_hash")
        checks.append((fh == code_hash, f"feature_hash {fh} == code {code_hash}"))
    passed = all(ok for ok, _ in checks)
    lines = [f"{'PASS' if ok else 'FAIL'} {line}" for ok, line in checks]
    f1, f1_min = kpis.get("triage_macro_f1"), float(cfg["triage_macro_f1_min"])
    lines.append(f"INFO triage macro F1 {_fmt(f1)} "
                 + (f">= {f1_min}: rules suffice" if f1 is not None and f1 >= f1_min
                    else f"< {f1_min}: a classifier on ops_resolution is due (R26)"))
    lines.append(f"INFO candidate coverage {_fmt(kpis.get('candidate_coverage'))}; ops-label precision "
                 f"validate {_fmt(kpis.get('ops_precision_validate'))}, test {_fmt(kpis.get('ops_precision_test'))}")
    return passed, lines
