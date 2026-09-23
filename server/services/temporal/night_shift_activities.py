"""Night Shift activities: prepare / execute / seal.

The execute activity carries a single-attempt RetryPolicy (maximum_attempts=1)
so Temporal never re-dispatches a post-consumption OpenCode spawn.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List, Optional

from temporalio import activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

from services.night_shift.adapter import NightShiftAdapter, mark_prepared
from services.night_shift.contracts import (
    NightShiftContractError,
)
from services.night_shift.store import (
    NightShiftStore,
    NightShiftStoreError,
)

# Exactly one Temporal attempt for the execution-causing activity.
NIGHT_SHIFT_EXECUTION_RETRY = RetryPolicy(maximum_attempts=1)


async def _store() -> NightShiftStore:
    from core.container import container

    return NightShiftStore(container.database())


@activity.defn(name="night_shift.prepare")
async def night_shift_prepare(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Validate grant bytes and create a RECEIVED → PREPARED execution."""
    try:
        store = await _store()
        adapter = NightShiftAdapter(store)
        grant_bytes = payload["grant_bytes"]
        if isinstance(grant_bytes, str):
            grant_bytes = grant_bytes.encode("utf-8")
        row = await adapter.admit(
            grant_bytes=grant_bytes,
            external_work_unit_ref=str(
                payload["external_work_unit_ref"]
            ),
            external_work_unit_revision=str(
                payload["external_work_unit_revision"]
            ),
        )
        row = await mark_prepared(store, row["execution_id"])
        return {
            "execution_id": row["execution_id"],
            "task_id": row["task_id"],
            "grant_id": row["grant_id"],
            "adapter_state": row["adapter_state"],
        }
    except (NightShiftContractError, NightShiftStoreError) as exc:
        raise ApplicationError(
            str(exc),
            type=type(exc).__name__,
            non_retryable=True,
        ) from exc


@activity.defn(name="night_shift.execute")
async def night_shift_execute(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Single-attempt execution path — SAFELY NON-EXECUTABLE in this slice.

    There is no durable OBO consumption transport yet, and Temporal
    serializes ``payload`` as JSON, so it can never carry a callable OBO
    port — this activity therefore never reads ``consume_grant`` /
    ``record_terminal`` from ``payload``. It constructs the adapter with
    the consumption port deliberately unbound; the adapter fails closed
    with ``OBO_CONSUMPTION_PORT_UNBOUND`` (terminalized + sealed receipt,
    no worker claim, no OpenCode spawn) and the failure is surfaced here
    as a non-retryable ``ApplicationError``. A later transport-binding
    slice will wire a real durable OBO consumption operation — until
    then the registered Temporal path stays non-executable rather than
    bypassing OBO.

    Scheduled with NIGHT_SHIFT_EXECUTION_RETRY so Temporal issues exactly
    one attempt. Post-consumption failures are terminal, never retried.
    """
    activity.heartbeat("night_shift.execute fail-closed (OBO port unbound)")
    try:
        store = await _store()
        # Consumption port intentionally UNBOUND — never read from the
        # serialized payload, never defaulted to a bypass.
        adapter = NightShiftAdapter(store)
        result = await adapter.execute(
            execution_id=str(payload["execution_id"]),
            budget_seconds=int(payload.get("budget_seconds") or 300),
            worktree=str(payload["worktree"]),
            agent=str(payload.get("agent") or "general"),
            message=str(payload["message"]),
            model=payload.get("model"),
        )
    except (NightShiftContractError, NightShiftStoreError) as exc:
        raise ApplicationError(
            str(exc),
            type=type(exc).__name__,
            non_retryable=True,
        ) from exc
    # The unbound adapter always fail-closes before claim/spawn; keep the
    # registered Temporal path non-executable until a transport-binding
    # slice exists.
    raise ApplicationError(
        str(result.get("error") or "OBO_CONSUMPTION_PORT_UNBOUND"),
        {
            "adapter_state": result["adapter_state"],
            "execution_status": result["execution_status"],
            "receipt_digest": result["receipt_digest"],
            "authority_violation_detected": result["receipt"][
                "authority_violation_detected"
            ],
        },
        type="NightShiftContractError",
        non_retryable=True,
    )


@activity.defn(name="night_shift.seal_receipt")
async def night_shift_seal_receipt(
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    """Idempotent seal: a second seal fails closed (unique constraints)."""
    try:
        store = await _store()
        return await store.seal_receipt(
            execution_id=str(payload["execution_id"]),
            grant_id=str(payload["grant_id"]),
            receipt_json=str(payload["receipt_json"]),
            receipt_digest=str(payload["receipt_digest"]),
        )
    except NightShiftStoreError as exc:
        raise ApplicationError(
            str(exc),
            type=type(exc).__name__,
            non_retryable=True,
        ) from exc


def collect_night_shift_activities() -> List[Any]:
    """Activities for worker registration (collect_agent_activities pattern)."""
    return [
        night_shift_prepare,
        night_shift_execute,
        night_shift_seal_receipt,
    ]


__all__ = [
    "NIGHT_SHIFT_EXECUTION_RETRY",
    "collect_night_shift_activities",
    "night_shift_execute",
    "night_shift_prepare",
    "night_shift_seal_receipt",
]
