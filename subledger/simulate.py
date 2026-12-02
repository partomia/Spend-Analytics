"""Balance-dependent generated legs: the credit-card cycle and the deposit credits and interest.

Pure numpy / pandas, run per card account and per deposit account (applyInPandas in
generate_legs). Amounts are integer paise. Every draw is a keyed hash (subledger/keyed.py) and
every amount depends only on days before it, so a run for day D+1 never changes day <= D:

- A month's credits are base * (1 + margin) + reversion * (buffer - balance at the month's
  start), at least credit_floor * base (a salary is never skipped): base is the account's debits over the calibration_days before the
  month, margin ~ N(credit_margin_mean, credit_margin_sd) per account and month, buffer is
  opening_months_of_spend * base. Credits that only chased last month's debits would make the
  balance a random walk (monthly spend varies by about 60%); the reversion keeps it near the
  buffer. The first month of an account that existed at opening_date uses its spend level as
  base: its debits over its first calibration_days (so runs start at history_start +
  calibration_days - 1).
- Interest accrues daily on the positive end-of-day balance (actual / 365, rounded to paise) and
  the quarter's accruals are credited on the last day of each interest_credit_months month.
- A card statement on statement_day carries the balance at that end of day, including interest
  on the previous statement's unpaid part (card_apr / 12). It is paid in full or at the minimum
  due, from the primary deposit account, within card_due_days.
"""

from __future__ import annotations

import calendar as _calendar
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta

import numpy as np
import pandas as pd

from subledger import keyed

LEG_COLUMNS = ["kind", "leg_type", "leg_id", "account_id", "card_account_id", "value_date", "txn_ts", "amount",
               "ext_ref", "counterparty", "month_first_day", "accruals", "min_balance", "neg_days"]
# applyInPandas output: kind = leg | month (one row per account-month: accruals and overdraft)
OUTPUT_SCHEMA = ("kind string, leg_type string, leg_id string, account_id string, card_account_id string, "
                 "value_date date, txn_ts timestamp, amount long, ext_ref string, counterparty string, "
                 "month_first_day date, accruals array<long>, min_balance long, neg_days int")


@dataclass(frozen=True)
class Params:
    seed: int
    as_of: date
    history_start: date
    opening_date: date
    calibration_days: int
    opening_months: float
    margin_mean: float
    margin_sd: float
    reversion: float
    credit_floor: float
    min_opening: int                          # paise
    fallback_level: dict                      # product -> paise per month
    p2p_share: float
    p2p_max: int
    salary_week_ends: tuple = ()              # Fridays of salary weeks
    interest_rate: dict = field(default_factory=dict)
    interest_credit_months: tuple = (3, 6, 9, 12)
    card_due_days: int = 20
    card_full_share: float = 0.7
    card_min_due_pct: float = 0.05
    card_min_due_floor: int = 20000           # paise
    card_apr: float = 0.42
    card_opening_max_util: float = 0.3

    @classmethod
    def from_settings(cls, g: dict, as_of: date, salary_week_ends, levels: dict, rates: dict) -> "Params":
        d = date.fromisoformat
        return cls(seed=int(g["seed"]), as_of=as_of, history_start=d(g["history_start"]),
                   opening_date=d(g["opening_date"]), calibration_days=int(g["calibration_days"]),
                   opening_months=float(g["opening_months_of_spend"]), margin_mean=float(g["credit_margin_mean"]),
                   margin_sd=float(g["credit_margin_sd"]), reversion=float(g["credit_reversion"]),
                   credit_floor=float(g["credit_floor"]),
                   min_opening=paise(g["min_opening_balance"]),
                   fallback_level={k: paise(v) for k, v in levels.items()}, p2p_share=float(g["inward_p2p_share"]),
                   p2p_max=int(g["inward_p2p_max_per_month"]), salary_week_ends=tuple(sorted(salary_week_ends)),
                   interest_rate=dict(rates),
                   interest_credit_months=tuple(int(m) for m in str(g["interest_credit_months"]).split(",")),
                   card_due_days=int(g["card_due_days"]), card_full_share=float(g["card_full_payment_share"]),
                   card_min_due_pct=float(g["card_min_due_pct"]), card_min_due_floor=paise(g["card_min_due_floor"]),
                   card_apr=float(g["card_apr"]), card_opening_max_util=float(g["card_opening_max_util"]))

    @property
    def first_as_of(self) -> date:
        """Earliest as_of for which the spend levels are complete (prefix stability)."""
        return self.history_start + timedelta(days=self.calibration_days - 1)


def paise(rupees) -> int:
    return int(round(float(rupees) * 100))


def _half_up(x: np.ndarray) -> np.ndarray:
    return np.floor(x + 0.5).astype(np.int64)


def month_starts(first: date, last: date) -> list[date]:
    out, m = [], first.replace(day=1)
    while m <= last:
        out.append(m)
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    return out


def month_end(m: date) -> date:
    return m.replace(day=_calendar.monthrange(m.year, m.month)[1])


def _ts(d: date, seed: int, *key, start_h: int = 0, span_h: int = 24) -> datetime:
    return datetime.combine(d, time(start_h)) + timedelta(seconds=int(keyed.u(seed, "ts", *key) * span_h * 3600))


def _leg(leg_type, leg_id, value_date, amount, account_id=None, card_account_id=None, txn_ts=None,
         ext_ref=None, counterparty=None) -> dict:
    return dict(kind="leg", leg_type=leg_type, leg_id=leg_id, account_id=account_id, card_account_id=card_account_id,
                value_date=value_date, txn_ts=txn_ts, amount=int(amount), ext_ref=ext_ref,
                counterparty=counterparty)


_NUMERIC = {"amount": "Int64", "min_balance": "Int64", "neg_days": "Int32"}


def _frame(rows: list[dict]) -> pd.DataFrame:
    """Rows as the applyInPandas output; a column that is all None stays object (Arrow cannot cast NaN)."""
    df = pd.DataFrame(rows, columns=LEG_COLUMNS)
    for c in LEG_COLUMNS:
        if c not in _NUMERIC:
            df[c] = df[c].astype(object).where(df[c].notna(), None)
    return df.astype(_NUMERIC)


def _dense(day0: date, n: int, dates, amounts) -> np.ndarray:
    out = np.zeros(n, dtype=np.int64)
    if len(dates):
        idx = np.array([(d - day0).days for d in dates], dtype=np.int64)
        ok = (idx >= 0) & (idx < n)
        np.add.at(out, idx[ok], np.asarray(amounts, dtype=np.int64)[ok])
    return out


# ------------------------------------------------------------------ credit card

def card_statement_dates(day0: date, issued_on: date, statement_day: int, as_of: date) -> list[date]:
    return [s for m in month_starts(day0, as_of) if issued_on < (s := m.replace(day=statement_day)) <= as_of
            and s >= day0]


def simulate_card(card: dict, dates, debits, p: Params) -> list[dict]:
    """card: card_account_id, primary_account_id, issued_on, statement_day, credit_limit (paise).
    dates / debits: the card's daily debits (spend and annual fees, paise)."""
    cid, issued = card["card_account_id"], card["issued_on"]
    rows, b0 = [], 0
    if issued <= p.opening_date:
        b0 = int(keyed.u(p.seed, "card_open", cid) * p.card_opening_max_util * card["credit_limit"])
        if b0 > 0:
            rows.append(_leg("OPENING_CARD", f"OC|{cid}", p.opening_date, b0, card_account_id=cid,
                             txn_ts=datetime.combine(p.opening_date, time(23, 59, 59))))
    day0 = max(p.history_start, issued)
    n = (p.as_of - day0).days + 1
    if n <= 0:
        return rows
    cum = np.cumsum(_dense(day0, n, dates, debits))
    adjust, revolving = 0, 0              # interest charged - payments made so far
    for s in card_statement_dates(day0, issued, int(card["statement_day"]), p.as_of):
        interest = int(_half_up(np.array([revolving * p.card_apr / 12]))[0]) if revolving > 0 else 0
        if interest:
            adjust += interest
            rows.append(_leg("CARD_INTEREST", f"CIN|{cid}|{s}", s, interest, card_account_id=cid,
                             txn_ts=datetime.combine(s, time(23, 0))))
        stmt = b0 + int(cum[(s - day0).days]) + adjust
        if stmt <= 0:
            revolving = 0
            continue
        if keyed.u(p.seed, "card_full", cid, s) < p.card_full_share:
            pay = stmt
        else:
            pay = min(stmt, max(int(np.ceil(stmt * p.card_min_due_pct)), p.card_min_due_floor))
        pay_day = s + timedelta(days=1 + int(keyed.u(p.seed, "card_pay", cid, s) * p.card_due_days))
        revolving = stmt - pay
        adjust -= pay
        if pay_day <= p.as_of:
            rows.append(_leg("CARD_PAYMENT", f"CPY|{cid}|{s}", pay_day, pay, account_id=card["primary_account_id"],
                             card_account_id=cid, txn_ts=_ts(pay_day, p.seed, cid, s, start_h=8, span_h=14)))
    return rows


def card_group(pdf: pd.DataFrame, p: Params) -> pd.DataFrame:
    """applyInPandas over one card account: card columns plus flow_date, debit (NULL date: no flows)."""
    first = pdf.iloc[0]
    card = {k: first[k] for k in ("card_account_id", "primary_account_id", "issued_on", "statement_day",
                                  "credit_limit")}
    flows = pdf[pdf["flow_date"].notna()]
    return _frame(simulate_card(card, list(flows["flow_date"]), list(flows["debit"]), p))


# ------------------------------------------------------------------ deposit account

def salary_date(month: date, account_id: str, p: Params) -> date:
    fridays = [w for w in p.salary_week_ends if w.year == month.year and w.month == month.month]
    base = fridays[0] if fridays else month + timedelta(days=2)
    d = base - timedelta(days=int(keyed.u(p.seed, "salary_day", account_id) * 5))
    return min(max(d, month), month_end(month))


def _credit_schedule(account_id: str, product: str, month: date, total: int, p: Params) -> list[tuple]:
    """(leg_type, leg_id, value_date, amount) of one month's credits."""
    if total <= 0:
        return []
    key = f"{account_id}|{month:%Y-%m}"
    if product == "SALARY":
        return [("SALARY", f"SAL|{key}", salary_date(month, account_id, p), total)]
    last = month_end(month).day
    neft = int(round(total * (1 - p.p2p_share)))
    out = [("NEFT_INWARD", f"NFT|{key}", month + timedelta(days=int(keyed.u(p.seed, "neft_day", key) * last)), neft)]
    k = 1 + int(keyed.u(p.seed, "p2p_n", key) * p.p2p_max)
    p2p, each = total - neft, (total - neft) // k
    for i in range(k):
        amt = each if i < k - 1 else p2p - each * (k - 1)
        day = month + timedelta(days=int(keyed.u(p.seed, "p2p_day", key, i) * last))
        out.append(("UPI_INWARD", f"UPI|{key}|{i}", day, amt))
    return [c for c in out if c[3] > 0]


def simulate_deposit(acct: dict, dates, debits, credits, p: Params) -> list[dict]:
    """acct: account_id, product, opened_on. dates / debits / credits: the account's daily posted
    debits and credits other than generated credits and interest (paise)."""
    aid, product, opened = acct["account_id"], acct["product"], acct["opened_on"]
    preexisting = opened <= p.opening_date
    day0 = p.history_start if preexisting else opened
    n = (p.as_of - day0).days + 1
    if n <= 0:
        return []
    debit = _dense(day0, n, dates, debits)
    other_credit = _dense(day0, n, dates, credits)
    cum_debit = np.concatenate([[0], np.cumsum(debit)])          # cum_debit[i] = debits before day i
    factor = 0.75 + 0.5 * keyed.u(p.seed, "level", aid)
    fallback = int(p.fallback_level.get(product, max(p.fallback_level.values())) * factor)
    rows: list[dict] = []
    gen = np.zeros(n, dtype=np.int64)

    cal = p.calibration_days
    if preexisting:
        level = int(cum_debit[min(cal, n)])                        # debits over the first cal days
        opening = max(p.min_opening, int(round(p.opening_months * level * factor)))
        rows.append(_leg("OPENING_DEPOSIT", f"OD|{aid}", p.opening_date, opening, account_id=aid,
                         txn_ts=datetime.combine(p.opening_date, time(23, 59, 59))))
        b0 = opening
    else:
        level, b0 = fallback, 0
        funding = max(p.min_opening, int(round(p.opening_months * fallback)))
        gen[0] += funding
        rows.append(_leg("NEFT_INWARD", f"NFT0|{aid}", opened, funding, account_id=aid,
                         txn_ts=_ts(opened, p.seed, aid, "open", start_h=9, span_h=9),
                         ext_ref=keyed.utr(p.seed, f"NFT0|{aid}", opened),
                         counterparty=f"REM{int(keyed.u(p.seed, 'remitter', aid) * 10000):04d}"))

    rate = p.interest_rate.get(product, 0.0)
    eod = np.zeros(n, dtype=np.int64)
    accrued = 0                                                    # since the last interest credit
    for m in month_starts(day0, p.as_of):
        lo, hi = max((m - day0).days, 0), min((month_end(m) - day0).days, n - 1) + 1
        opening_bal = int(eod[lo - 1]) if lo > 0 else b0
        if preexisting or m > opened:                              # the funding covers the opening month
            if preexisting and m == day0.replace(day=1):
                base = level
            else:
                w_lo, w_hi = max(lo - cal, 0), lo
                observed = w_hi - w_lo
                base = (int(cum_debit[w_hi] - cum_debit[w_lo]) * cal // observed) if observed >= cal // 2 else fallback
            margin = p.margin_mean + p.margin_sd * keyed.z(p.seed, "margin", aid, f"{m:%Y-%m}")
            target = p.opening_months * base
            total = int(round(max(p.credit_floor * base, base * (1.0 + margin) + p.reversion * (target - opening_bal))))
            for leg_type, leg_id, d, amt in _credit_schedule(aid, product, m, total, p):
                if day0 <= d <= p.as_of:
                    gen[(d - day0).days] += amt
                    ts = _ts(d, p.seed, leg_id, start_h=6 if leg_type == "SALARY" else 0,
                             span_h=4 if leg_type == "SALARY" else 24)
                    ref = keyed.rrn(p.seed, leg_id, ts) if leg_type == "UPI_INWARD" else keyed.utr(p.seed, leg_id, d)
                    who = (f"EMP{int(keyed.u(p.seed, 'employer', aid) * 500):03d}" if leg_type == "SALARY" else
                           f"REM{int(keyed.u(p.seed, 'remitter', leg_id) * 10000):04d}")
                    rows.append(_leg(leg_type, leg_id, d, amt, account_id=aid, txn_ts=ts, ext_ref=ref,
                                     counterparty=who))
        eod[lo:hi] = opening_bal + np.cumsum(gen[lo:hi] + other_credit[lo:hi] - debit[lo:hi])
        accrual = (_half_up(np.maximum(eod[lo:hi], 0) * rate / 365) if rate > 0
                   else np.zeros(hi - lo, dtype=np.int64))
        accrued += int(accrual.sum())
        last = day0 + timedelta(days=hi - 1)
        if rate > 0 and m.month in p.interest_credit_months and last == month_end(m) and accrued > 0:
            rows.append(_leg("INTEREST_CREDIT", f"INT|{aid}|{last}", last, accrued, account_id=aid,
                             txn_ts=datetime.combine(last, time(23, 30))))
            eod[hi - 1] += accrued                                 # the day's accrual is on the balance before it
            accrued = 0
        rows.append(dict(kind="month", account_id=aid, month_first_day=day0 + timedelta(days=lo),
                         accruals=accrual.tolist(), min_balance=int(eod[lo:hi].min()),
                         neg_days=int((eod[lo:hi] < 0).sum())))
    return rows


def deposit_group(pdf: pd.DataFrame, p: Params) -> pd.DataFrame:
    """applyInPandas over one deposit account: account columns plus flow_date, debit, credit."""
    first = pdf.iloc[0]
    acct = {k: first[k] for k in ("account_id", "product", "opened_on")}
    flows = pdf[pdf["flow_date"].notna()]
    return _frame(simulate_deposit(acct, list(flows["flow_date"]), list(flows["debit"]), list(flows["credit"]), p))
