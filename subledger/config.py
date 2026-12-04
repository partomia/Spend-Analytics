"""Load config/subledger.yaml, gl_chart.yaml and posting_rules.yaml with env var overrides.

Same pattern as spend/config.py. Any scalar in subledger.yaml can be overridden with
SUBL_<SECTION>_<KEY>, e.g. SUBL_STORAGE_BACKEND=impala or SUBL_BREAKS_TIMING_RATE=0.02.
Database and table names are templates resolved after overrides, so changing the prefix
renames everything. The GL chart and posting rules are not overridable: they are the
accounting, and their content hash goes into every journal line (rules_version).
"""

from __future__ import annotations

import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path

try:
    import yaml
except ImportError:  # the CDE env ships ruamel.yaml (Great Expectations), not always PyYAML
    yaml = None
    from ruamel.yaml import YAML

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = Path(os.environ.get("SUBL_CONFIG_DIR", ROOT / "config"))
DATABASES = ("bronze", "silver", "gold", "ref", "spend_bronze", "spend_silver", "spend_ref")
OWN_DATABASES = ("bronze", "silver", "gold", "ref")


def _coerce(value: str, like):
    if isinstance(like, bool):
        return value.strip().lower() in ("1", "true", "yes", "on")
    if isinstance(like, int):
        return int(value)
    if isinstance(like, float):
        return float(value)
    return value


def _apply_env(cfg: dict) -> dict:
    for section, values in cfg.items():
        if not isinstance(values, dict):
            continue
        for key, current in values.items():
            env = os.environ.get(f"SUBL_{section}_{key}".upper())
            if env is not None:
                values[key] = _coerce(env, current)
    return cfg


def _resolve_names(cfg: dict) -> dict:
    dbs = cfg["databases"]
    prefix = dbs["prefix"]
    for key in DATABASES:
        dbs[key] = dbs[key].format(prefix=prefix)
    if float(cfg["sample"]["fraction"]) < 1:       # a smoke run (R35): only the sub-ledger's own outputs move
        sfx = cfg["sample"]["db_suffix"]
        for key in OWN_DATABASES:
            dbs[key] += sfx
        cfg["storage"]["artifacts_dir"] += sfx
        cfg["tracking"]["experiment"] += sfx
    cfg["tables"] = {k: v.format(**dbs) for k, v in cfg["tables"].items()}
    return cfg


def sample_fraction() -> float:
    """The share of Spend's customers a run reads (R35); 1.0 = the full book."""
    return float(settings()["sample"]["fraction"])


def _load(name: str) -> dict:
    text = (CONFIG_DIR / name).read_text()
    if yaml is not None:
        return yaml.safe_load(text)
    return YAML(typ="safe").load(text)


@lru_cache(maxsize=1)
def settings() -> dict:
    return _resolve_names(_apply_env(_load("subledger.yaml")))


def use_db_prefix(prefix: str | None) -> None:
    """A CDE job's --db-prefix (Spend's job convention): the SUBL_DATABASES_PREFIX override."""
    if prefix:
        os.environ["SUBL_DATABASES_PREFIX"] = prefix
        settings.cache_clear()


@lru_cache(maxsize=1)
def gl_chart() -> dict[str, dict]:
    """GL code -> account (name, type, normal, control_for, clearing, net_zero_daily, sub_key)."""
    return {a["code"]: a for a in _load("gl_chart.yaml")["accounts"]}


@lru_cache(maxsize=1)
def posting_rules() -> dict:
    return _load("posting_rules.yaml")


@lru_cache(maxsize=1)
def rules_version() -> str:
    """Content hash of the GL chart and posting rules, stamped on every journal line."""
    blob = json.dumps({"gl": _load("gl_chart.yaml"), "rules": _load("posting_rules.yaml")}, sort_keys=True)
    return hashlib.sha256(blob.encode()).hexdigest()[:12]


def table(key: str) -> str:
    return settings()["tables"][key]


def deposit_products() -> list[str]:
    return [p.strip() for p in str(settings()["generator"]["deposit_products"]).split(",") if p.strip()]


def generator_map(key: str) -> dict[str, float]:
    """A "K:v,K:v" generator setting (fallback_monthly_level, card_limit_base) as a dict."""
    pairs = (p.split(":") for p in str(settings()["generator"][key]).split(",") if p.strip())
    return {k.strip(): float(v) for k, v in pairs}


def interest_rate(product: str) -> float:
    return float(settings()["generator"].get(f"interest_rate_{product.lower()}", 0.0))


def control_gl(product: str) -> str:
    """The control GL that sums the customer accounts of a product (DEPOSIT in posting rules)."""
    hits = [code for code, a in gl_chart().items() if product in (a.get("control_for") or [])]
    if len(hits) != 1:
        raise KeyError(f"product {product}: {len(hits)} control GLs in gl_chart.yaml, expected 1")
    return hits[0]
