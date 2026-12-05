#!/usr/bin/env python3
"""
R41 out-of-sample check (Phase 4c): R2's false matches among the pairs that are new on one night,
that is in recon_match at --as-of but not at the previous as_of, against break_truth. The date and
network rule was tuned on the 2026-12-03 book, so only nights after it are out of sample.
Read-only, through Impala. Prints the counts by tier step and every false pair.

  python scripts/subl_r2_oos.py --as-of 2026-12-04
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("SUBL_DATABASES_PREFIX", "rsingh_spend_anl")


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", required=True, type=date.fromisoformat)
    args = p.parse_args(argv)
    import pandas as pd

    from spend.storage import get_storage
    from subledger import config

    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 20)
    st, t = get_storage("impala"), config.table
    for name in ("recon_match", "break_truth", "journal_line", "settlement_line"):
        st.execute(f"REFRESH {t(name)}")
    d, prev = f"'{args.as_of}'", f"'{args.as_of - timedelta(days=1)}'"
    clean = lambda c: f"regexp_replace(upper({c}), '[^A-Z0-9]', '')"  # noqa: E731
    df = st.query(f"""
WITH cur AS (SELECT journal_id, line_no, stl_line_id, gl_code FROM {t('recon_match')} WHERE as_of = {d} AND rule_tier = 'R2'),
old AS (SELECT journal_id, line_no, stl_line_id FROM {t('recon_match')} WHERE as_of = {prev} AND rule_tier = 'R2'),
new AS (SELECT cur.* FROM cur LEFT ANTI JOIN old ON old.journal_id = cur.journal_id AND old.line_no = cur.line_no
        AND old.stl_line_id = cur.stl_line_id),
tp AS (SELECT DISTINCT journal_id, stl_line_id FROM {t('break_truth')} WHERE journal_id IS NOT NULL AND stl_line_id IS NOT NULL),
ts AS (SELECT DISTINCT stl_line_id FROM {t('break_truth')} WHERE stl_line_id IS NOT NULL)
SELECT new.gl_code, new.journal_id, new.line_no, new.stl_line_id, jl.ext_ref l_ref, sl.ext_ref s_ref,
       jl.posting_date l_date, sl.txn_date s_date, jl.gl_sub_key l_net, sl.network s_net,
       {clean('jl.ext_ref')} != {clean('sl.ext_ref')} truncated,
       (tp.journal_id IS NOT NULL OR (ts.stl_line_id IS NULL AND jl.ext_ref = sl.ext_ref)) correct
FROM new JOIN {t('journal_line')} jl ON jl.journal_id = new.journal_id AND jl.line_no = new.line_no
JOIN {t('settlement_line')} sl ON sl.stl_line_id = new.stl_line_id
LEFT JOIN tp ON tp.journal_id = new.journal_id AND tp.stl_line_id = new.stl_line_id
LEFT JOIN ts ON ts.stl_line_id = new.stl_line_id""")
    has_prev = int(st.query(f"SELECT count(*) n FROM {t('recon_match')} WHERE as_of = {prev}").n[0]) > 0
    if not has_prev:
        print(f"no recon_match snapshot at {prev}: every pair counts as new")
    n_false = int((~df.correct).sum()) if len(df) else 0
    print(f"as_of {args.as_of}: new R2 pairs {len(df)}, false {n_false}")
    if len(df):
        print(pd.crosstab(df.truncated.map({True: "truncated", False: "normalised"}), df.correct))
    if n_false:
        print(df[~df.correct].to_string(index=False))
    return 1 if n_false else 0


if __name__ == "__main__":
    sys.exit(main())
