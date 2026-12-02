"""Decision 3 / R3: the on-us payee account is hash(seed, payee_vpa) over the eligible deposit
accounts in account_id order, the payer's excluded, and the first assignment wins."""

import random
from datetime import date, timedelta

from subledger import keyed, onus

SEED = 20261202


def _brute(vpas, accounts, seed):
    out = {}
    for vpa, first, payer in vpas:
        elig = sorted(a for a in accounts if a[2] <= first and a[1] != payer)
        out[vpa] = elig[int(keyed.u(seed, "onus", vpa) * len(elig))][0] if elig else None
    return out


def _world(n_acc=300, n_vpa=400, seed=7):
    rng = random.Random(seed)
    start = date(2025, 1, 1)
    accounts = [(f"A{rng.randrange(10**6):06d}", f"C{i // 2:04d}", start + timedelta(days=rng.randrange(400)))
                for i in range(n_acc)]
    accounts = list({a[0]: a for a in accounts}.values())
    vpas = [(f"p{i}@dbnk", start + timedelta(days=rng.randrange(450)), f"C{rng.randrange(n_acc // 2):04d}")
            for i in range(n_vpa)]
    return vpas + [("early@dbnk", start - timedelta(days=1), "C0000")], accounts


def test_matches_a_brute_force_scan():
    vpas, accounts = _world()
    got = {r["payee_vpa"]: r["account_id"] for r in onus.assign(vpas, accounts, SEED)}
    assert got == _brute(vpas, accounts, SEED)
    assert sum(v is None for v in got.values()) > 0, "some VPAs predate every account"


def test_never_the_payers_account_and_prefix_stable():
    vpas, accounts = _world(seed=11)
    owner = {a[0]: a[1] for a in accounts}
    rows = onus.assign(vpas, accounts, SEED)
    payer = {v[0]: v[2] for v in vpas}
    assert all(owner[r["account_id"]] != payer[r["payee_vpa"]] for r in rows if r["account_id"])
    # accounts opened later do not move an existing assignment
    later = accounts + [(f"Z{i:05d}", "CNEW", date(2027, 1, 1)) for i in range(50)]
    assert onus.assign(vpas, later, SEED) == rows


def test_first_assignment_wins():
    vpas, accounts = _world(seed=3)
    rows = onus.assign(vpas, accounts, SEED)
    pinned = {rows[0]["payee_vpa"]: {**rows[0], "account_id": "KEPT", "assigned_run_id": "r0"}}
    again = onus.assign(vpas, accounts, SEED, pinned)
    assert again[0]["account_id"] == "KEPT" and again[1:] == rows[1:]
