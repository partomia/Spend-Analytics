"""The match model's gate inputs and KPIs in pandas, for the pandas-only CAI jobs (R44, Decision 64).

evaluation.TruthLabels and evaluation.model_kpis, ported: the answer key, the window's rule
matches and the team's confirmations come from SQL (subledger/gold_reader.py: Impala on CAI, Spark
SQL locally), the joins to the ledger items run in the engine, and the KPIs are computed in pandas
on the frames match_training_labelled gives. tests/subledger/test_jobs.py checks that both give the same
KPIs on the same world. The only module besides evaluation.py that reads subl_ref.break_truth.
"""

from __future__ import annotations

from datetime import date

import pandas as pd

from subledger.recon_names import CLEARING
from subledger.evaluation_core import ACTIONS, EXCEPTIONS, RULE_TIERS, _lb_n, _rate, operating_point, \
    pr_curve_svg, triage_truth, wilson_lower  # noqa: F401  (re-exported for evaluate_models)
from subledger.gold_reader import Gold, d

TRUTH = "break_truth"


def _in(values) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _ledger_items(g: Gold, as_of: date) -> str:
    """recon.ledger_items' item_id, journal_id and raw ext_ref: the posting leg's clearing lines."""
    return (f"SELECT concat_ws('#', journal_id, CAST(line_no AS STRING)) AS item_id, journal_id, ext_ref AS l_ref "
            f"FROM {g.src('journal_line')} jl WHERE leg = 'posting' AND gl_code IN ({_in(sorted(CLEARING))}) "
            f"AND posting_date <= {d(as_of)}")


def _truth_cte(g: Gold, as_of: date) -> str:
    return (f"led AS ({_ledger_items(g, as_of)}), "
            f"truth AS (SELECT led.item_id AS l_item, bt.stl_line_id, bt.break_type, bt.detail, bt.stl_file, "
            f"CAST(ABS(COALESCE(bt.ledger_amount, bt.settled_amount)) AS DOUBLE) AS amount "
            f"FROM {g.src(TRUTH)} bt LEFT JOIN led ON bt.journal_id = led.journal_id "
            f"WHERE bt.known_on <= {d(as_of)})")


def truth(g: Gold, as_of: date) -> pd.DataFrame:
    """TruthLabels.truth: l_item, stl_line_id, break_type, detail, stl_file, amount."""
    return g.query(f"WITH {_truth_cte(g, as_of)} SELECT * FROM truth")


def rules_counts(g: Gold, as_of: date, lo: date, hi: date) -> tuple[int, int]:
    """(rule matches R1-R4 dated in [lo, hi], how many of them are correct) by TruthLabels.label."""
    rm = lambda name, extra: (f"SELECT journal_id, line_no, stl_line_id, rule_tier, matched_on "  # noqa: E731
                              f"FROM {g.src(name)} r WHERE {extra}")
    sql = (f"WITH {_truth_cte(g, as_of)}, "
           f"links AS (SELECT DISTINCT l_item AS l_id, stl_line_id FROM truth "
           f"WHERE l_item IS NOT NULL AND stl_line_id IS NOT NULL), "
           f"tstl AS (SELECT DISTINCT stl_line_id FROM truth WHERE stl_line_id IS NOT NULL), "
           f"stl AS (SELECT stl_line_id, ext_ref AS s_ref FROM {g.src('settlement_line')} sl "
           f"WHERE settle_date <= {d(as_of)}), "
           f"rules AS (SELECT concat_ws('#', journal_id, CAST(line_no AS STRING)) AS l_id, stl_line_id FROM ("
           f"{rm('recon_match', f'as_of = {d(as_of)}')} UNION ALL "
           f"{rm('recon_match_exact', f'matched_on <= {d(as_of)}')}) u "
           f"WHERE rule_tier IN ({_in(RULE_TIERS)}) AND stl_line_id IS NOT NULL "
           f"AND matched_on >= {d(lo)} AND matched_on <= {d(hi)}) "
           f"SELECT COUNT(*) AS n, SUM(CASE WHEN lk.l_id IS NOT NULL OR (ts.stl_line_id IS NULL AND led.l_ref = s.s_ref) "
           f"THEN 1 ELSE 0 END) AS ok FROM rules r "
           f"LEFT JOIN links lk ON r.l_id = lk.l_id AND r.stl_line_id = lk.stl_line_id "
           f"LEFT JOIN tstl ts ON r.stl_line_id = ts.stl_line_id "
           f"LEFT JOIN led ON r.l_id = led.item_id LEFT JOIN stl s ON r.stl_line_id = s.stl_line_id")
    row = g.query(sql).iloc[0]
    return int(row["n"] or 0), int(0 if pd.isna(row["ok"]) else row["ok"])


def confirmations(g: Gold, as_of: date, lo: date, hi: date) -> pd.DataFrame:
    """The team's CONFIRM_MATCH pairs first confirmed in [lo, hi]: l_id, stl_line_id, action_date."""
    df = g.query(f"SELECT concat_ws('#', journal_id, CAST(line_no AS STRING)) AS l_id, stl_line_id, "
                 f"MIN(action_date) AS action_date FROM {g.src('ops_resolution')} o "
                 f"WHERE action_type = 'CONFIRM_MATCH' AND journal_id IS NOT NULL AND stl_line_id IS NOT NULL "
                 f"AND action_date >= {d(lo)} AND action_date <= {d(hi)} AND action_date <= {d(as_of)} "
                 f"GROUP BY concat_ws('#', journal_id, CAST(line_no AS STRING)), stl_line_id")
    df["action_date"] = pd.to_datetime(df["action_date"]).dt.date
    return df


class Truth:
    """TruthLabels on a truth frame: correct(df) for pairs carrying l_ext_ref and s_ext_ref."""

    def __init__(self, t: pd.DataFrame):
        self.truth = t
        lk = t[t["l_item"].notna() & t["stl_line_id"].notna()]
        self.links = lk[["l_item", "stl_line_id", "break_type", "stl_file"]].rename(
            columns={"l_item": "l_id"}).drop_duplicates()
        self._pairs = set(zip(self.links["l_id"], self.links["stl_line_id"]))
        self._stl = set(t.loc[t["stl_line_id"].notna(), "stl_line_id"])

    def correct(self, df: pd.DataFrame) -> pd.Series:
        """Kleene logic, as Spark's: NULL when the pair is no true link, the line has no truth row and
        a reference is missing."""
        if not len(df):
            return pd.Series([], dtype="boolean")
        true = pd.array([p in self._pairs for p in zip(df["l_id"], df["stl_line_id"])], dtype="boolean")
        clean_line = pd.array(~df["stl_line_id"].isin(self._stl).to_numpy(), dtype="boolean")
        lr, sr = df["l_ext_ref"], df["s_ext_ref"]
        eq = pd.array((lr == sr).to_numpy(), dtype="boolean")
        eq[(lr.isna() | sr.isna()).to_numpy()] = pd.NA
        return pd.Series(true | (clean_line & eq), index=df.index)

    def label(self, df: pd.DataFrame) -> pd.Series:
        """correct as a plain bool (NULL is not correct): label_pandas'."""
        return self.correct(df).fillna(False).astype(bool)


def model_kpis(as_of: date, window: tuple[date, date], decisions: pd.DataFrame, pairs: pd.DataFrame,
               breaks: pd.DataFrame, triage: pd.DataFrame, tl: Truth, rules: tuple[int, int],
               manual: pd.DataFrame) -> dict:
    """evaluation.model_kpis on pandas frames: decisions and pairs carry l_ext_ref and s_ext_ref;
    rules is rules_counts' (n, correct), manual confirmations' frame of the window."""
    from sklearn.metrics import f1_score

    lo, hi = window
    if "band" not in decisions.columns:
        decisions = decisions.assign(band="AUTO_MATCH")
    dec = decisions[["break_side", "item_id", "l_id", "stl_line_id", "score_date", "score", "band",
                     "l_ext_ref", "s_ext_ref"]].copy()
    dec["correct"] = tl.correct(dec)
    by_band = {b: (len(x), int(x["correct"].fillna(False).sum())) for b, x in dec.groupby("band")}

    rn, rok = rules
    n_manual = len(manual)
    m = manual.merge(dec[["l_id", "stl_line_id", "score_date", "band"]], on=["l_id", "stl_line_id"])
    m = m[m["score_date"] < m["action_date"]]
    first = pd.DataFrame({"band": m["band"].to_numpy(),
                          "saved": [(a - s).days for a, s in zip(m["action_date"], m["score_date"])]})

    links = tl.links
    bl = set(breaks.loc[breaks["break_side"] == "LEDGER", "item_id"])
    bs = set(breaks.loc[breaks["break_side"] == "SETTLEMENT", "item_id"])
    t = pd.concat([links[links["l_id"].isin(bl)], links[links["stl_line_id"].isin(bs)]]).drop_duplicates()
    cand = set(zip(pairs["l_id"], pairs["stl_line_id"]))
    flags = dec.assign(_m=(dec["band"] == "AUTO_MATCH").astype(int), _s=(dec["band"] == "SUGGEST").astype(int)
                       ).groupby(["l_id", "stl_line_id"])[["_m", "_s"]].max()
    keys = list(zip(t["l_id"], t["stl_line_id"]))
    t = t.assign(_c=[int(k in cand) for k in keys],
                 _m=[int(flags["_m"].get(k, 0)) for k in keys], _s=[int(flags["_s"].get(k, 0)) for k in keys])

    def recall(by: str) -> dict:
        g = t.assign(_k=t[by].astype(object).where(t[by].notna(), None)).groupby("_k", dropna=False)
        rows = [(None if pd.isna(k) else k, x) for k, x in g]
        out = {}
        for k, x in sorted(rows, key=lambda r: str(r[0])):
            n, c, m_, s = len(x), int(x["_c"].sum()), int(x["_m"].sum()), int(x["_s"].sum())
            out[k] = {"true_pairs": n, "in_candidates": c, "auto_matched": m_, "suggested": s,
                      "recall": _rate(m_, n), "recall_with_suggest": _rate(m_ + s, n), "coverage": _rate(c, n)}
        return out

    tt = tl.truth
    bt = (tt.loc[tt["l_item"].notna(), ["l_item", "break_type"]].rename(columns={"l_item": "l_id", "break_type": "_bt"})
          .drop_duplicates(["l_id"]))
    wrong = dec[dec["correct"].eq(False).fillna(False).astype(bool)].merge(bt, on="l_id", how="left")
    false_by: dict = {}
    for (b, k), x in wrong.assign(_bt=wrong["_bt"].where(wrong["_bt"].notna(), None)).groupby(
            ["band", "_bt"], dropna=False):
        false_by.setdefault(b, {})[str(k if isinstance(k, str) else None or "clean item")] = len(x)

    def band(name: str) -> dict:
        n, ok = by_band.get(name, (0, 0))
        saved = first.loc[first["band"] == name, "saved"]
        return {"matches": n, "false_matches": n - ok, "precision": round(ok / n, 6) if n else None,
                "wilson_lb": wilson_lower(ok, n), "false_by_break_type": false_by.get(name, {}),
                "confirmations_first": len(saved), "share_of_manual": round(len(saved) / n_manual, 6)
                if n_manual else None, "median_days_saved": float(saved.median()) if len(saved) else None}

    bands = {b: band(b) for b in sorted(set(decisions["band"]) | {"AUTO_MATCH", "SUGGEST"})}
    auto = bands["AUTO_MATCH"]
    n_a, ok_a = auto["matches"], auto["matches"] - auto["false_matches"]

    f1, f1_detail = None, {}
    if len(triage):
        tri = triage[["break_side", "item_id", "triage_action", "amount"]]
        tr_l = tt[tt["l_item"].notna()].assign(item_id=lambda x: x["l_item"], break_side="LEDGER",
                                                _single=lambda x: x["stl_line_id"].isna())
        tr_s = tt[tt["stl_line_id"].notna()].assign(item_id=lambda x: x["stl_line_id"], break_side="SETTLEMENT",
                                                     _single=True)
        cols = ["break_side", "item_id", "break_type", "detail", "_single"]
        tr = (pd.concat([tr_l[cols], tr_s[cols]]).sort_values(["break_side", "item_id", "_single", "break_type"],
                                                              na_position="first", kind="mergesort")
              .drop_duplicates(["break_side", "item_id"]).drop(columns="_single"))
        rows = tri.merge(tr, on=["break_side", "item_id"], how="left")
        dup_item = (rows["break_type"] == "DUPLICATE") & (rows["break_side"] == "LEDGER")
        rows["truth_action"] = [
            "MATCH" if dd else triage_truth(b if isinstance(b, str) else None, dt, a)
            for b, dt, a, dd in zip(rows["break_type"], rows["detail"], rows["amount"], dup_item)]
        labels_ = [a for a in ACTIONS if a in set(rows["truth_action"]) | set(rows["triage_action"])]
        f1 = round(float(f1_score(rows["truth_action"], rows["triage_action"], labels=labels_, average="macro")), 4)
        per = f1_score(rows["truth_action"], rows["triage_action"], labels=labels_, average=None)
        f1_detail = {"breaks": len(rows), "per_label_f1": {lb: round(float(v), 4) for lb, v in zip(labels_, per)},
                     "truth": rows["truth_action"].value_counts().to_dict(),
                     "predicted": rows["triage_action"].value_counts().to_dict(),
                     "confusion": rows.groupby(["truth_action", "triage_action"]).size().rename("n").reset_index()
                     .to_dict("records")}

    n_t, c_t, m_t, s_t = len(t), int(t["_c"].sum()), int(t["_m"].sum()), int(t["_s"].sum())
    return {
        "test_window": [str(lo), str(hi)], "bands": bands,
        "model_matches": n_a, "model_false_matches": n_a - ok_a, "model_precision": auto["precision"],
        "model_precision_wilson_lb": auto["wilson_lb"], "model_false_by_break_type": auto["false_by_break_type"],
        "rules_matches": rn, "rules_false_matches": rn - rok,
        "combined_precision": round((ok_a + rok) / (n_a + rn), 6) if n_a + rn else None,
        "manual_confirmations": n_manual, "automated_confirmations": auto["confirmations_first"],
        "automation_share": auto["share_of_manual"], "median_days_saved": auto["median_days_saved"],
        "one_click_confirmations": bands["SUGGEST"]["confirmations_first"],
        "one_click_share": bands["SUGGEST"]["share_of_manual"],
        "one_click_median_days_saved": bands["SUGGEST"]["median_days_saved"],
        "candidate_coverage": _rate(c_t, n_t), "test_true_pairs": n_t,
        "model_recall": _rate(m_t, n_t), "recall_with_suggest": _rate(m_t + s_t, n_t),
        "recall_by_break_type": recall("break_type"), "recall_by_file": recall("stl_file"),
        "triage_macro_f1": f1, "triage": f1_detail,
    }
