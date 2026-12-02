"""On-us UPI P2P payee accounts (Decision 3, ruling R3).

A payee VPA on the bank's own handle gets one deposit account, chosen by hash(seed, payee_vpa)
over the deposit accounts that are ACTIVE, opened on or before the VPA's first transaction date
and not the payer's, ordered by account_id. The first assignment wins: a VPA already in
subl_ref.onus_vpa_account keeps its account, so the mapping is prefix-stable as accounts open.

The k-th eligible account is found with a Fenwick tree over account_id order, filled in opened_on
order while the VPAs are swept by date: O((accounts + VPAs) log accounts) on the driver.
"""

from __future__ import annotations

from bisect import bisect_right
from datetime import date

from subledger import keyed


class _Fenwick:
    def __init__(self, n: int):
        self.n, self.tree, self.log = n, [0] * (n + 1), 1 << max(n.bit_length() - 1, 0)

    def add(self, i: int) -> None:
        i += 1
        while i <= self.n:
            self.tree[i] += 1
            i += i & -i

    def prefix(self, i: int) -> int:
        """Elements at positions <= i."""
        i, s = i + 1, 0
        while i > 0:
            s += self.tree[i]
            i -= i & -i
        return s

    def kth(self, k: int) -> int:
        """Position of the k-th (0-based) element."""
        pos, rem, step = 0, k + 1, self.log
        while step:
            if pos + step <= self.n and self.tree[pos + step] < rem:
                pos += step
                rem -= self.tree[pos]
            step >>= 1
        return pos


def assign(vpas: list[tuple[str, date, str]], accounts: list[tuple[str, str, date]], seed: int,
           existing: dict[str, dict] | None = None) -> list[dict]:
    """vpas: (payee_vpa, first_txn_date, payer_cif); accounts: eligible (account_id, cif, opened_on).
    Returns one row per VPA: payee_vpa, account_id (None if no account is eligible), cif,
    first_txn_date, n_eligible."""
    existing = existing or {}
    ordered = sorted(accounts)
    pos = {a[0]: i for i, a in enumerate(ordered)}
    by_open = sorted(ordered, key=lambda a: (a[2], a[0]))
    open_dates = [a[2] for a in by_open]
    by_cif: dict[str, list[str]] = {}
    for aid, cif, _ in ordered:
        by_cif.setdefault(cif, []).append(aid)

    tree, added, out = _Fenwick(len(ordered)), 0, []
    for vpa, first, payer in sorted(vpas, key=lambda v: (v[1], v[0])):
        if vpa in existing:
            out.append(existing[vpa])
            continue
        upto = bisect_right(open_dates, first)
        while added < upto:
            tree.add(pos[by_open[added][0]])
            added += 1
        own = sorted(pos[a] for a in by_cif.get(payer, []) if ordered[pos[a]][2] <= first)
        n = added - len(own)
        if n <= 0:
            out.append(dict(payee_vpa=vpa, account_id=None, cif=None, first_txn_date=first, n_eligible=0))
            continue
        k = int(keyed.u(seed, "onus", vpa) * n)
        # the k-th eligible account skipping the payer's: shift k by the payer accounts before it
        target = k
        for _ in range(len(own) + 1):
            p = tree.kth(target)
            shift = sum(1 for o in own if o <= p)
            if k + shift == target:
                break
            target = k + shift
        aid, cif, _ = ordered[p]
        out.append(dict(payee_vpa=vpa, account_id=aid, cif=cif, first_txn_date=first, n_eligible=n))
    return out
