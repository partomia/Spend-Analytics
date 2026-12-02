"""Keyed hashes: every generated value is drawn from sha256(seed | stream | key | ...) (Decision 7),
so a value depends on its own key and date only, never on another account or a later day.

Each function has a Python form (the simulation, on executors) and a Spark Column form (the jobs);
tests/subledger/test_keyed.py checks they agree. External references are derived from the event or
leg id the same way: RRN for UPI and ATM, ARN for cards, UTR for NEFT and net banking.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from statistics import NormalDist

HEX_DIGITS = 13                       # 52 bits: exact in a double
_SCALE = float(16 ** HEX_DIGITS)
_NORMAL = NormalDist()
BANK_CODE = "DBNK"                    # the bank's IFSC prefix (UTR) and UPI handle (@dbnk)
ACQUIRER_BIN = "412345"               # ARN acquirer id


def _hex(seed: int, *parts) -> str:
    return hashlib.sha256("|".join(str(p) for p in (seed, *parts)).encode()).hexdigest()


def u(seed: int, *parts) -> float:
    """Uniform [0, 1) from the key."""
    return int(_hex(seed, *parts)[:HEX_DIGITS], 16) / _SCALE


def z(seed: int, *parts) -> float:
    """Standard normal from the key."""
    return _NORMAL.inv_cdf(min(max(u(seed, *parts), 1e-12), 1 - 1e-12))


def digits(seed: int, n: int, *parts) -> str:
    """n decimal digits (n <= 18) from the key."""
    return str(int(_hex(seed, *parts)[:15], 16) % 10 ** n).zfill(n)


def _yddd(d: date) -> str:
    return f"{d.year % 10}{d.timetuple().tm_yday:03d}"


def rrn(seed: int, ref_id: str, ts: datetime) -> str:
    """12-digit retrieval reference number: YDDD HH + 6 digits."""
    return f"{_yddd(ts.date())}{ts.hour:02d}{digits(seed, 6, 'rrn', ref_id)}"


def arn(seed: int, ref_id: str, d: date) -> str:
    """23-digit acquirer reference number: 7, acquirer BIN, YDDD, 12 digits."""
    return f"7{ACQUIRER_BIN}{_yddd(d)}{digits(seed, 12, 'arn', ref_id)}"


def utr(seed: int, ref_id: str, d: date) -> str:
    """16-character NEFT / net banking UTR: bank code, N, YDDD, 7 digits."""
    return f"{BANK_CODE}N{_yddd(d)}{digits(seed, 7, 'utr', ref_id)}"


# ------------------------------------------------------------------ Spark forms

def _hex_col(seed: int, *cols):
    from pyspark.sql import functions as F
    return F.sha2(F.concat_ws("|", F.lit(str(seed)), *[F.col(c) if isinstance(c, str) else c for c in cols]), 256)


def u_col(seed: int, *cols):
    """Spark form of u(); string arguments are column names, others Columns (use F.lit for constants)."""
    from pyspark.sql import functions as F
    return F.conv(F.substring(_hex_col(seed, *cols), 1, HEX_DIGITS), 16, 10).cast("double") / F.lit(_SCALE)


def digits_col(seed: int, n: int, *cols):
    from pyspark.sql import functions as F
    v = F.pmod(F.conv(F.substring(_hex_col(seed, *cols), 1, 15), 16, 10).cast("long"), F.lit(10 ** n))
    return F.lpad(v.cast("string"), n, "0")


def _yddd_col(d):
    from pyspark.sql import functions as F
    return F.concat(F.pmod(F.year(d), F.lit(10)).cast("string"), F.lpad(F.dayofyear(d).cast("string"), 3, "0"))


def rrn_col(seed: int, ref_col: str, ts_col: str):
    from pyspark.sql import functions as F
    return F.concat(_yddd_col(F.to_date(ts_col)), F.lpad(F.hour(ts_col).cast("string"), 2, "0"),
                    digits_col(seed, 6, F.lit("rrn"), ref_col))


def arn_col(seed: int, ref_col: str, date_col: str):
    from pyspark.sql import functions as F
    return F.concat(F.lit("7" + ACQUIRER_BIN), _yddd_col(F.col(date_col)), digits_col(seed, 12, F.lit("arn"), ref_col))


def utr_col(seed: int, ref_col: str, date_col: str):
    from pyspark.sql import functions as F
    return F.concat(F.lit(BANK_CODE + "N"), _yddd_col(F.col(date_col)), digits_col(seed, 7, F.lit("utr"), ref_col))
