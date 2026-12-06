"""The pandas half of the match model's evaluation (R24, R30, R31), without Spark: the operating
point on the validation window, the Wilson bound, the triage truth and the PR-curve plot.
evaluation.py (Spark) and evaluation_pd.py (the pandas-only CAI jobs, R44) both use it."""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pandas as pd

from subledger import config
from subledger.recon_names import TIERS
from subledger.triage import ACTIONS  # noqa: F401  (re-exported)

RULE_TIERS = TIERS
EXCEPTIONS = ("MISSING_IN_SETTLEMENT", "MISSING_IN_LEDGER", "DUPLICATE")


def _rate(a, b) -> float | None:
    return round(a / b, 4) if b else None


def wilson_lower(ok: int, n: int, z: float = 1.959964) -> float | None:
    """The Wilson score interval's lower bound of ok / n (95% by default)."""
    if not n:
        return None
    p = ok / n
    centre = p + z * z / (2 * n)
    margin = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return round((centre - margin) / (1 + z * z / n), 6)


def triage_truth(break_type, detail, amount: float) -> str:
    """The R26 / R28 / R33 resolution a break truly calls for (None: a clean item, it settles: MATCH)."""
    exception = break_type in EXCEPTIONS or (break_type == "REVERSAL" and not str(detail).startswith("two_sided"))
    if break_type is None or not exception:
        return "MATCH"
    if abs(amount) <= float(config.settings()["ops"]["writeoff_threshold"]):
        return "WRITE_OFF"
    if break_type in ("MISSING_IN_SETTLEMENT", "DUPLICATE") or (
            break_type == "REVERSAL" and str(detail).startswith("timeout")):
        return "CLAIM"
    if break_type in ("REVERSAL", "MISSING_IN_LEDGER"):
        return "CUSTOMER_CREDIT"
    return "ESCALATE"


def _curve_point(dec: pd.DataFrame, n_true: int, n_ops_pos: int) -> dict:
    n, ok = len(dec), int(dec["truth"].sum())
    lab = dec[dec["label"].notna()]
    on, ook = len(lab), int((lab["label"] == 1).sum())
    ltok = int(lab["truth"].sum())
    return {"matches": n, "truth_correct": ok, "truth_precision": round(ok / n, 6) if n else None,
            "truth_wilson_lb": wilson_lower(ok, n), "truth_recall": round(ok / n_true, 6) if n_true else None,
            "ops_labelled": on, "ops_precision": round(ook / on, 6) if on else None,
            "ops_recall": round(ook / n_ops_pos, 6) if n_ops_pos else None,
            "labelled_truth_precision": round(ltok / on, 6) if on else None}


def operating_point(val: pd.DataFrame, truth: pd.Series, ops5_precision: float = 0.997) -> dict:
    """R30 (Decision 50): the two bands on the validation window from its scored candidate pairs
    (val: score, label from ops_resolution, the pair columns decide needs) and their truth labels.

    The curve is decide's one-to-one matches at a grid of thresholds (model.operating_point.grid
    ranks of the matches at the lowest score, geometric towards the top), with precision and recall
    against the team's labels (on the labelled matches) and against the answer key. The noise gap is
    the answer key's precision minus the labels' precision on the same labelled matches, at the
    lowest threshold whose matches are >= suggest_truth_precision correct (the SUGGEST floor: the
    widest set of matches the bands use, enough labelled ones to measure it). AUTO_MATCH is the lowest threshold whose ops-label precision is at least
    auto_precision - gap, while its truth precision and Wilson 95% lower bound are both at least
    auto_precision; SUGGEST is the lowest threshold below it whose matches are at least
    suggest_truth_precision correct (the curve's precision; the band's own precision, the pairs
    decide_bands puts between the two, is reported as suggest_band). Also the Phase 5 rule (ops-label precision >= ops5_precision
    by match_model.threshold) on the same model, for the side by side."""
    from subledger import match_model
    op = config.settings()["model"]["operating_point"]
    target, s_floor, k = float(op["auto_precision"]), float(op["suggest_truth_precision"]), int(op["grid"])
    v = val.assign(truth=truth.to_numpy())
    scores = v["score"].to_numpy()
    n_true = int(v.loc[v["truth"], ["l_id", "stl_line_id"]].drop_duplicates().shape[0])
    n_ops_pos = int((v["label"] == 1).sum())
    base = match_model.decide(v, scores, float(scores.min()) if len(v) else 0.0)
    desc = np.sort(base["score"].to_numpy())[::-1]
    if not len(desc):
        return {"auto_threshold": None, "suggest_threshold": None, "noise_gap": None, "curve": [],
                "reason": "no validation candidates"}
    ranks = np.unique(np.r_[np.linspace(1, len(desc), k), np.geomspace(1, len(desc), k)].round().astype(int))
    grid = np.unique(desc[ranks - 1])[::-1]
    curve = []
    for t in grid:
        dec = match_model.decide(v, scores, float(t))
        curve.append({"threshold": float(t), **_curve_point(dec, n_true, n_ops_pos)})
    ok_floor = [c for c in curve if c["truth_precision"] is not None and c["truth_precision"] >= s_floor]
    gap_at = ok_floor[-1] if ok_floor else curve[0]
    gap = (round(gap_at["labelled_truth_precision"] - gap_at["ops_precision"], 6)
           if gap_at["ops_precision"] is not None else None)
    ops_target = target - (gap or 0.0)
    auto = [c for c in curve if c["ops_precision"] is not None and c["ops_precision"] >= ops_target
            and (c["truth_precision"] or 0) >= target and (c["truth_wilson_lb"] or 0) >= target]
    auto_pt = auto[-1] if auto else None
    # the most validation matches any threshold reaches with truth precision >= target: the LB's ceiling
    best = max((c for c in curve if (c["truth_precision"] or 0) >= target), key=lambda c: c["matches"],
               default=None)
    out = {"grid_points": len(curve), "validation_candidates": len(v), "validation_true_pairs": n_true,
           "noise_gap": gap, "noise_gap_at": gap_at, "ops_target": round(ops_target, 6),
           "auto_threshold": auto_pt["threshold"] if auto_pt else None, "auto_point": auto_pt,
           "widest_truth_precise_point": best, "curve": curve}
    if auto_pt is None:
        out["reason"] = (f"no threshold has ops precision >= {ops_target:.4f} with truth precision and Wilson LB "
                         f">= {target}: at most {best['matches'] if best else 0} matches reach truth precision "
                         f"{target} (zero false matches need >= {_lb_n(target)} for the LB)")
    sug_pt = None
    if auto_pt is not None and ok_floor and ok_floor[-1]["threshold"] < auto_pt["threshold"]:
        sug_pt = ok_floor[-1]
        band = match_model.decide_bands(v, scores, auto_pt["threshold"], sug_pt["threshold"])
        out["suggest_band"] = _curve_point(band[band["band"] == "SUGGEST"], n_true, n_ops_pos)
    out["suggest_threshold"] = sug_pt["threshold"] if sug_pt else None
    out["suggest_point"] = sug_pt
    lab = v[v["label"].notna()]
    t5 = match_model.threshold(lab["score"].to_numpy(), lab["label"].to_numpy(), ops5_precision)
    out["phase5"] = {"rule": f"ops-label precision >= {ops5_precision}", "threshold": t5,
                     **_curve_point(match_model.decide(v, scores, t5), n_true, n_ops_pos)}
    return out


def _lb_n(target: float) -> int:
    """The fewest matches, all correct, whose Wilson 95% lower bound reaches target."""
    n = 1
    while (wilson_lower(n, n) or 0) < target:
        n += 1
    return n


def pr_curve_svg(op: dict, path: Path) -> None:
    """The validation precision-recall curves, ops labels and answer key, as an SVG (no plotting
    library in the environment)."""
    w, h, m = 640, 420, 50
    pts = [c for c in op["curve"] if c["truth_precision"] is not None]
    y0 = 0.9                                       # the bands live near 1; lower points sit on the axis
    x = lambda r: m + (w - 2 * m) * (r or 0)  # noqa: E731
    y = lambda p: h - m - (h - 2 * m) * ((max(p, y0) - y0) / (1 - y0))  # noqa: E731

    def line(xk, yk, colour):
        xy = " ".join(f"{x(c[xk]):.1f},{y(c[yk]):.1f}" for c in pts if c[yk] is not None and c[xk] is not None)
        return f'<polyline fill="none" stroke="{colour}" stroke-width="2" points="{xy}"/>'

    marks = []
    for key, colour in (("auto_point", "#2a7"), ("suggest_point", "#d80"), ("phase5", "#888")):
        c = op.get(key)
        if c and c.get("truth_recall") is not None:
            marks.append(f'<circle cx="{x(c["truth_recall"]):.1f}" cy="{y(c["truth_precision"]):.1f}" r="5" '
                         f'fill="{colour}"/><text x="{x(c["truth_recall"]) + 8:.1f}" '
                         f'y="{y(c["truth_precision"]) - 6:.1f}" font-size="11">{key} {c["threshold"]:.5f}</text>')
    ticks = "".join(f'<text x="{m - 8}" y="{y(p) + 4:.1f}" font-size="10" text-anchor="end">{p:.3f}</text>'
                    for p in np.linspace(y0, 1, 6))
    xt = "".join(f'<text x="{x(r):.1f}" y="{h - m + 16}" font-size="10" text-anchor="middle">{r:.1f}</text>'
                 for r in np.linspace(0, 1, 6))
    target = float(config.settings()["model"]["operating_point"]["auto_precision"])
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" font-family="sans-serif">'
           f'<rect width="{w}" height="{h}" fill="white"/>'
           f'<line x1="{m}" y1="{h - m}" x2="{w - m}" y2="{h - m}" stroke="black"/>'
           f'<line x1="{m}" y1="{m}" x2="{m}" y2="{h - m}" stroke="black"/>{ticks}{xt}'
           f'<line x1="{m}" y1="{y(target):.1f}" x2="{w - m}" y2="{y(target):.1f}" stroke="#c33" '
           f'stroke-dasharray="4"/>'
           + line("truth_recall", "truth_precision", "#1f5fbf") + line("ops_recall", "ops_precision", "#bf1f5f")
           + "".join(marks)
           + f'<text x="{w / 2}" y="20" font-size="13" text-anchor="middle">Validation precision-recall: answer key '
             f'(blue) vs ops labels (red); noise gap {op.get("noise_gap")}</text>'
           f'<text x="{w / 2}" y="{h - 10}" font-size="11" text-anchor="middle">recall</text></svg>')
    path.write_text(svg)
