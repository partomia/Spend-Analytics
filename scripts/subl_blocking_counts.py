#!/usr/bin/env python3
"""
Read-only Impala counts of the match blocking on the cluster book: the pairs each block (amount,
reference, batch) produces and the pairs per break (median, p99, max), for

  training  every break up to --as-of against the other side's items open on its break day
            (features.items / breaks / pool / _blocked, before R45)
  snapshot  the open items of break_queue as of --as-of, ledger against settlement
            (match_candidates.build, the nightly stage)

The items are rebuilt in SQL from journal_line and settlement_line as features.items does (expected
settlement date and batch from recon.expected_settlement, the first rule match and team action from
first_dates). The block counts are exact for both sides; the union of the blocks is not
deduplicated, so the block sum is an upper bound of the pairs.

  set -a; source .env; set +a
  python scripts/subl_blocking_counts.py --as-of 2026-12-05 [--mode training|snapshot|both]
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from subledger import config  # noqa: E402
from subledger.recon_names import CLEARING, TIERS  # noqa: E402


def items_sql(a: str) -> str:
    """CTEs led_i / stl_i: one row per item with features.items' columns (no OPS ledger items)."""
    s, r = config.settings()["settlement"], config.settings()["recon"]
    S, G = config.table("journal_line").split(".")[0], config.table("recon_match").split(".")[0]
    n = int(r["ref_norm_length"])
    base = float(r["candidate_amount_base"])
    sign = "case gl_code " + " ".join(f"when '{g}' then {v}" for g, (_, v, _) in CLEARING.items()) + " end"
    gls = ", ".join(f"'{g}'" for g in CLEARING)
    tiers = ", ".join(f"'{t}'" for t in TIERS)
    upi, neft = int(s["upi_cycles_per_day"]), int(s["neft_batches_per_day"])

    def slot(k):
        return f"cast(floor((hour(txn_ts) * 60 + minute(txn_ts)) * {k} / 1440) as int) + 2"

    def bkt(col):
        return f"cast(floor(ln(greatest(abs({col}), 0.01)) / ln({base})) as int)"

    return f"""
rm as (
  select journal_id, line_no, stl_line_id, matched_on from {G}.recon_match_exact
   where matched_on <= {a} and rule_tier in ({tiers})
  union all
  select journal_id, line_no, stl_line_id, matched_on from {G}.recon_match where as_of = {a} and rule_tier in ({tiers})),
tk as (select journal_id, line_no, stl_line_id, action_date from {G}.ops_resolution
        where action_date <= {a} and action_type in ('CONFIRM_MATCH', 'ADJUSTMENT', 'WRITE_OFF', 'AGED_TRANSFER')),
ld as (select id, min(c) closed_on, min(t) taken_on from (
         select concat_ws('#', journal_id, cast(line_no as string)) id, matched_on c, cast(null as date) t
           from rm where journal_id is not null
         union all
         select concat_ws('#', journal_id, cast(line_no as string)), cast(null as date), action_date
           from tk where journal_id is not null) u group by id),
sd as (select id, min(c) closed_on, min(t) taken_on from (
         select stl_line_id id, matched_on c, cast(null as date) t from rm where stl_line_id is not null
         union all
         select stl_line_id, cast(null as date), action_date from tk where stl_line_id is not null) u group by id),
jl as (
  select concat_ws('#', journal_id, cast(line_no as string)) id, gl_code, gl_sub_key network,
         ({sign}) * (dr_amount - cr_amount) amount, posting_date txn_date,
         case when gl_code = '2320' then cast(null as string) else counterparty end cp,
         regexp_replace(regexp_replace(upper(coalesce(ext_ref, '')), '[^A-Z0-9]', ''), '^0+', '') rn0,
         cast(txn_ts as date) d0, {slot(upi)} upi_s, {slot(neft)} neft_s
    from {S}.journal_line
   where leg = 'posting' and gl_code in ({gls}) and posting_date <= {a}
     and not coalesce(event_type like 'OPS\\\\_%', false)),
jl2 as (
  select *, case when gl_code in ('2300', '2310') then (case when upi_s > {upi} then date_add(d0, 1) else d0 end)
                 when gl_code = '2320' then date_add(d0, {int(s['card_lag_days'])})
                 when gl_code = '2330' then date_add(d0, {int(s['atm_lag_days'])})
                 when gl_code = '2340' then date_add(d0, {int(s['bbps_lag_days'])})
                 when gl_code = '2350' then (case when neft_s > {neft} then date_add(d0, 1) else d0 end) end exp_d,
            case when gl_code in ('2300', '2310') then (case when upi_s > {upi} then 1 else upi_s end)
                 when gl_code = '2350' then (case when neft_s > {neft} then 1 else neft_s end)
                 when gl_code = '2330' then 1 end exp_c
    from jl),
led_i as (
  select 'L' side, j.id, gl_code, cast(sign(amount) as int) sgn, {bkt('amount')} bkt,
         case when length(rn0) > {n} then substr(rn0, length(rn0) - {n - 1}, {n}) else rn0 end ref_norm,
         txn_date, txn_date avail, exp_d break_on, cp,
         case when gl_code in ('2300', '2310') then concat_ws('|', 'UPI', from_timestamp(exp_d, 'yyyyMMdd'), lpad(cast(exp_c as string), 2, '0'))
              when gl_code = '2320' then concat_ws('|', 'CARD', coalesce(network, 'NA'), from_timestamp(exp_d, 'yyyyMMdd'))
              when gl_code = '2330' then concat_ws('|', 'ATM', from_timestamp(exp_d, 'yyyyMMdd'))
              when gl_code = '2340' then concat_ws('|', 'BBPS', from_timestamp(exp_d, 'yyyyMMdd'))
              when gl_code = '2350' then concat_ws('|', 'NEFT', from_timestamp(exp_d, 'yyyyMMdd'), lpad(cast(exp_c as string), 2, '0')) end batch,
         d.closed_on, d.taken_on
    from jl2 j left join ld d on d.id = j.id),
stl_i as (
  select 'S' side, l.stl_line_id id, gl_code, cast(sign(amount) as int) sgn, {bkt('amount')} bkt,
         coalesce(ext_ref_norm, '') ref_norm, txn_date, settle_date avail, settle_date break_on,
         case when gl_code = '2320' then cast(null as string) else counterparty end cp, batch_id batch,
         d.closed_on, d.taken_on
    from {S}.settlement_line l left join sd d on d.id = l.stl_line_id
   where settle_date <= {a})"""


BLOCKS = {
    # (pool group columns, break-to-pool join on the grouped pool p and break group b)
    "amount": (["gl_code", "sgn", "bkt", "txn_date"],
               "p.gl_code = b.gl_code and p.sgn = b.sgn and p.bkt between b.bkt - 1 and b.bkt + 1"
               " and p.txn_date between date_sub(b.txn_date, {w}) and date_add(b.txn_date, {w})"),
    "ref": (["gl_code", "ref_norm"], "p.gl_code = b.gl_code and p.ref_norm = b.ref_norm and b.ref_norm != ''"),
    "batch": (["gl_code", "sgn", "batch", "cp"],
              "p.gl_code = b.gl_code and p.sgn = b.sgn and p.batch = b.batch and p.cp = b.cp"),
}


def dist_sql(bg: str, pg: str, on: str, keys: list[str], day: bool) -> str:
    """Pairs per break from the grouped breaks bg (keys, nb) and the grouped pool pg (keys, np)."""
    dj = " and p.d = b.d" if day else ""
    bk = ", ".join(f"b.{k}" for k in keys) + (", b.d" if day else "")
    return f"""
pairs as (select {bk}, b.nb, coalesce(sum(p.np), 0) per_break
            from {bg} b left join {pg} p on {on}{dj} group by {bk}, b.nb),
cum as (select per_break, nb, sum(nb) over (order by per_break rows unbounded preceding) c,
               sum(nb) over () tot from pairs)
select sum(nb * per_break) pairs, sum(nb) breaks,
       min(case when c >= 0.5 * tot then per_break end) p50,
       min(case when c >= 0.99 * tot then per_break end) p99, max(per_break) max_per_break
  from cum"""


def training_sql(a: str, block: str, side: str | None = None) -> str:
    h = int(config.settings()["model"]["pool_horizon_days"])
    w = int(config.settings()["recon"]["candidate_window_days"])
    keys, on = BLOCKS[block]
    k = ", ".join(keys)
    only = f" and side = '{side}'" if side else ""
    return f"""with {items_sql(a)},
it as (select * from led_i union all select * from stl_i),
brk as (select * from it where break_on <= {a} and (closed_on is null or closed_on > break_on)
                              and (taken_on is null or taken_on >= break_on){only}),
pl as (select *, least(coalesce(date_sub(closed_on, 1), date '9999-12-31'), coalesce(taken_on, date '9999-12-31'),
                        date_add(txn_date, {h}), {a}) open_end from it),
nums as (select row_number() over (order by stl_line_id) - 1 n
           from (select stl_line_id from {config.table('settlement_line')} limit {h + 2}) t),
pday as (select side, {k}, date_add(avail, n) d from pl join nums on n <= datediff(open_end, avail)
          where open_end >= avail),
pg as (select side, {k}, d, count(*) np from pday group by side, {k}, d),
bg as (select side, {k}, break_on d, count(*) nb from brk group by side, {k}, break_on),
{dist_sql("bg", "pg", on.format(w=w) + " and p.side != b.side", ["side", *keys], True)[1:]}"""


def snapshot_sql(a: str, block: str, side: str | None = None) -> str:
    """Per ledger item (side L, the default) or per settlement line (side S) of the same pair set."""
    w = int(config.settings()["recon"]["candidate_window_days"])
    keys, on = BLOCKS[block]
    k = ", ".join(keys)
    bq = config.table("break_queue")
    lg = f"(select {k}, count(*) n from led_i join ol on ol.item_id = led_i.id group by {k})"
    sg = f"(select {k}, count(*) n from stl_i join os on os.item_id = stl_i.id group by {k})"
    b, p = (sg, lg) if side == "S" else (lg, sg)
    return f"""with {items_sql(a)},
ol as (select item_id from {bq} where as_of = {a} and item_side = 'LEDGER' and status != 'SUSPENSE'),
os as (select item_id from {bq} where as_of = {a} and item_side = 'SETTLEMENT' and status != 'SUSPENSE'),
bg as (select {k}, n nb from {b} x),
pg as (select {k}, n np from {p} y),
{dist_sql("bg", "pg", on.format(w=w), keys, False)[1:]}"""


def main() -> int:
    from spend.storage import get_storage

    p = argparse.ArgumentParser()
    p.add_argument("--as-of", required=True)
    p.add_argument("--mode", choices=["training", "snapshot", "both"], default="both")
    p.add_argument("--db-prefix", default=None)
    p.add_argument("--side", choices=["L", "S"], default=None,
                   help="the breaks of one side (training) / per item of one side (snapshot, default L)")
    p.add_argument("--blocks", default=",".join(BLOCKS))
    p.add_argument("--print-sql", action="store_true")
    args = p.parse_args()
    config.use_db_prefix(args.db_prefix)
    a = f"date '{args.as_of}'"
    st = get_storage("impala")
    modes = ["snapshot", "training"] if args.mode == "both" else [args.mode]
    print(f"{'mode':9} {'block':7} {'side':4} {'pairs':>14} {'breaks':>10} {'p50':>8} {'p99':>8} {'max':>10} {'secs':>6}")
    for mode in modes:
        for block in args.blocks.split(","):
            sql = (training_sql if mode == "training" else snapshot_sql)(a, block, args.side)
            if args.print_sql:
                print(sql)
            t0 = time.time()
            r = st.query(sql).iloc[0]
            print(f"{mode:9} {block:7} {args.side or '-':4} {int(r.pairs or 0):>14,} {int(r.breaks or 0):>10,} {int(r.p50 or 0):>8,} "
                  f"{int(r.p99 or 0):>8,} {int(r.max_per_break or 0):>10,} {time.time() - t0:>6.0f}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
