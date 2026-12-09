"""The match model's gate (R24, R31, Decisions 45 and 51), on the test window, in spend.gate's
PASS / FAIL form.

  operating point  evaluate_models found an AUTO_MATCH threshold on the validation window (R30)
  precision        AUTO_MATCH matches vs the answer key >= gate.auto_match_precision_min, false count shown
  lower bound      its Wilson 95% lower bound >= gate.auto_match_wilson_lb_min; with too few matches for
                   that bound even at zero false matches, a FAIL that says so (the window is not widened)
  combined         rules + AUTO_MATCH matches of the window vs the answer key >= gate.combined_precision_min
  automation       the share of the team's manual confirmations AUTO_MATCH made first, and the median
                   days to close it saved: both > 0
  positives        the test window holds >= gate.min_test_positives ops-confirmed pairs
  feature_hash     the run's feature definition equals the code's
  stability        (R49, stability()) at least gate.stability_min_passes of the refits on permuted orders
                   of the same training rows pass the checks above, each at its own operating point
Reported, not gated: the SUGGEST band (precision, the one-click share of the manual confirmations,
median days saved), the noise gap, candidate coverage, recall, triage macro F1 (R26: below
gate.triage_macro_f1_min a separate classifier is due, not a FAIL), and the Phase 5 operating point
(ops precision >= 0.997) on the same model and window.

A KPI that could not be measured fails its check. A FAIL keeps the previous champion; the
thresholds are not loosened.
"""

from __future__ import annotations

from spend.gate import _fmt


def _band(b: dict | None) -> str:
    b = b or {}
    return (f"{b.get('matches')} matches, {b.get('false_matches')} false, precision {_fmt(b.get('precision'))}, "
            f"Wilson LB {_fmt(b.get('wilson_lb'))}, {_fmt(b.get('share_of_manual'))} of manual confirmations "
            f"first, median days saved {_fmt(b.get('median_days_saved'))}")


def evaluate(kpis: dict, cfg: dict, code_hash: str | None = None) -> tuple[bool, list[str]]:
    checks = []
    auto = kpis.get("auto_threshold")
    checks.append((auto is not None, f"AUTO_MATCH operating point on validation: threshold {_fmt(auto)}, "
                                     f"noise gap {_fmt(kpis.get('noise_gap'))}"
                                     + (f" ({kpis.get('operating_point_reason')})" if auto is None else "")))
    p, lb, n, false = (kpis.get(k) for k in ("model_precision", "model_precision_wilson_lb", "model_matches",
                                              "model_false_matches"))
    floor, lb_floor = float(cfg["auto_match_precision_min"]), float(cfg["auto_match_wilson_lb_min"])
    checks.append((p is not None and p >= floor,
                   f"AUTO_MATCH precision vs truth {_fmt(p)} >= {floor} ({false} false of {n})"))
    need = kpis.get("min_auto_matches_for_lb")
    few = n is not None and need is not None and n < need
    checks.append((lb is not None and lb >= lb_floor,
                   f"AUTO_MATCH Wilson 95% lower bound {_fmt(lb)} >= {lb_floor}"
                   + (f": too few matches ({n} < {need}, the fewest whose bound can reach it)" if few else "")))
    c, cfloor = kpis.get("combined_precision"), float(cfg["combined_precision_min"])
    checks.append((c is not None and c >= cfloor, f"combined rules + AUTO_MATCH precision {_fmt(c)} >= {cfloor}"))
    a = kpis.get("automation_share")
    checks.append((a is not None and a > 0, f"AUTO_MATCH automation share {_fmt(a)} > 0 "
                                            f"({kpis.get('automated_confirmations')} of "
                                            f"{kpis.get('manual_confirmations')} manual confirmations first)"))
    d = kpis.get("median_days_saved")
    checks.append((d is not None and d > 0, f"AUTO_MATCH median days to close saved {_fmt(d)} > 0"))
    tp, need_tp = kpis.get("test_positives"), int(cfg["min_test_positives"])
    checks.append((tp is not None and tp >= need_tp, f"test positives {tp} >= {need_tp}"
                                                     + (" (window widened)" if kpis.get("window_widened") else "")))
    if code_hash is not None:
        fh = kpis.get("feature_hash")
        checks.append((fh == code_hash, f"feature_hash {fh} == code {code_hash}"))
    passed = all(ok for ok, _ in checks)
    lines = [f"{'PASS' if ok else 'FAIL'} {line}" for ok, line in checks]
    bands = kpis.get("bands") or {}
    released = "one-click with maker-checker" if kpis.get("suggest_released") else "not released: REVIEW_RANKED (R34)"
    lines.append(f"INFO SUGGEST (threshold {_fmt(kpis.get('suggest_threshold'))}, {released}, "
                 f"never posted): {_band(bands.get('SUGGEST'))}")
    lines.append(f"INFO AUTO_MATCH (threshold {_fmt(auto)}): {_band(bands.get('AUTO_MATCH'))}")
    lines.append(f"INFO Phase 5 operating point (ops precision >= 0.997, threshold "
                 f"{_fmt(kpis.get('phase5_threshold'))}), same model and window: {_band(bands.get('PHASE5'))}")
    f1, f1_min = kpis.get("triage_macro_f1"), float(cfg["triage_macro_f1_min"])
    lines.append(f"INFO triage macro F1 {_fmt(f1)} "
                 + (f">= {f1_min}: rules suffice" if f1 is not None and f1 >= f1_min
                    else f"< {f1_min}: a classifier on ops_resolution is due (R26)"))
    lines.append(f"INFO candidate coverage {_fmt(kpis.get('candidate_coverage'))}; recall AUTO_MATCH "
                 f"{_fmt(kpis.get('model_recall'))}, with SUGGEST {_fmt(kpis.get('recall_with_suggest'))}; "
                 f"ops-label precision of AUTO_MATCH validate {_fmt(kpis.get('ops_precision_validate'))}, "
                 f"test {_fmt(kpis.get('ops_precision_test'))}")
    return passed, lines


def _span(summary: dict, key: str, fmt: str) -> str:
    s = summary.get(key) or {}
    if s.get("min") is None:
        return "n/a"
    return " / ".join(format(s[k], fmt) for k in ("min", "median", "max"))


def stability(st: dict | None, cfg: dict) -> tuple[bool, str]:
    """R49: at least gate.stability_min_passes of the permuted-order refits pass; not measured is a FAIL."""
    need = int(cfg["stability_min_passes"])
    runs = (st or {}).get("runs") or []
    if not runs:
        return False, f"FAIL stability (R49): not measured; needs >= {need} permuted-order refits that pass"
    k, s = sum(bool(r["passed"]) for r in runs), st["summary"]
    ok = k >= need
    return ok, (f"{'PASS' if ok else 'FAIL'} stability (R49): {k} of {len(runs)} permuted-order refits pass "
                f"(>= {need}); min / median / max: AUTO threshold {_span(s, 'auto_threshold', '.4f')}, "
                f"false matches {_span(s, 'false_matches', '.0f')}, Wilson LB {_span(s, 'wilson_lb', '.5f')}")


def with_stability(passed: bool, lines: list[str], st: dict | None, cfg: dict) -> tuple[bool, list[str]]:
    """evaluate()'s result with the R49 check after its PASS / FAIL lines: PASS needs both."""
    ok, line = stability(st, cfg)
    n = sum(1 for x in lines if x.startswith(("PASS ", "FAIL ")))
    return passed and ok, [*lines[:n], line, *lines[n:]]
