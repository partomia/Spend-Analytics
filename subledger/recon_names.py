"""The clearing GLs and rule tiers, without Spark: the pandas-only CAI jobs need them too (R44)."""

# clearing GL -> (settlement file, sign, the rule whose settlement lines book a batch)
CLEARING = {
    "2300": ("npci_upi", -1, "UPI_OUTWARD"),
    "2310": ("npci_upi", +1, "UPI_INWARD"),
    "2320": ("card_network", -1, "CARD_DEBIT"),
    "2330": ("atm_switch", -1, "ATM_OFFUS"),
    "2340": ("bbps", -1, "NB_BILLPAY"),
    "2350": ("neft_inward", +1, "NEFT_INWARD"),
}
TIERS = ("R1", "R2", "R3", "R4")
# the reconciliation team's journal event types (OPS_CUSTOMER_CREDIT, ...)
OPS_PREFIX = "OPS_"
