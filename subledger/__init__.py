"""Retail deposit and card sub-ledger with settlement reconciliation (docs/SUBLEDGER_PLAN.md).

A second product on Spend Analytics' banking dataset. It reads Spend's silver, ref and
bronze.card_master read-only, pinned to a snapshot, and writes only <prefix>_subl_*.
"""
