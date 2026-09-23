"""ACA Night Shift Execution Adapter — minimal isolated OpenCode worker.

Sits beside OBO's frozen execution handoff. OBO remains authoritative for
grants, receipts, and acceptance; this package never claims OBO acceptance.
"""

from services.night_shift.contracts import (
    ADAPTER_STATES,
    EXECUTION_COMPLETED,
    FAILED_INFRASTRUCTURE,
    CANCELLED,
    BUDGET_EXHAUSTED,
    OPENCODE_BINARY_PATH,
    OPENCODE_SHA256,
    OPENCODE_VERSION,
    canonical_receipt_bytes,
    receipt_digest,
)

__all__ = [
    "ADAPTER_STATES",
    "EXECUTION_COMPLETED",
    "FAILED_INFRASTRUCTURE",
    "CANCELLED",
    "BUDGET_EXHAUSTED",
    "OPENCODE_BINARY_PATH",
    "OPENCODE_SHA256",
    "OPENCODE_VERSION",
    "canonical_receipt_bytes",
    "receipt_digest",
]
