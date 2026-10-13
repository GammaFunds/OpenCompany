"""Night Shift execution adapter — crash-window-safe OpenCode worker.

State machine (OpenCompany side, not OBO grant lifecycle):

    RECEIVED → PREPARED → CONSUMPTION_CONFIRMED → WORKER_RUNNING
        → TERMINAL → RECEIPT_SEALED

Crash Window A: durable ``consumption_attempted`` marker is written
*before* any OBO consume call, while the state REMAINS PREPARED.
``CONSUMPTION_CONFIRMED`` is written only after the OBO consume returns
a positively confirmed success. Ambiguous post-request state (attempted
but unconfirmed) fails closed terminally — never re-consume, never
confirm, never spawn.

Crash Window A port gate: execution requires an explicitly bound OBO
consumption operation. An unbound port fails closed with
``OBO_CONSUMPTION_PORT_UNBOUND`` BEFORE any consumption attempt, worker
claim, or spawn — no worker/model/tool execution without authoritative
OBO consumption.

Crash Window B: durable worker-launch claim is written *before* the
subprocess spawn, and is accepted ONLY from ``CONSUMPTION_CONFIRMED``.
An uncertain claim never spawns a second worker.

After consumption: no retry, no relaunch, no resume, no grant reuse,
no ProcessManager restart, no generic Temporal retry. Any subsequent
coding execution requires a new execution_id, fresh admission, and a
new grant_id.
"""

from __future__ import annotations

import inspect
from typing import Any, Callable, Optional

from services.night_shift.contracts import (
    ADAPTER_STATES,
    BUDGET_EXHAUSTED,
    CANCELLED,
    EXECUTOR_CLASS,
    EXECUTION_COMPLETED,
    FAILED_INFRASTRUCTURE,
    NightShiftContractError,
    canonical_receipt_bytes,
    evidence_ref,
    grant_id_from_bytes,
    receipt_digest,
    sort_evidence_refs,
    validate_grant_bytes,
)
from services.night_shift.opencode_runner import (
    digest_of_stdout,
    run_opencode,
)
from services.night_shift.store import (
    NightShiftStore,
    NightShiftStoreError,
)

# OBO consumption port. MUST be explicitly bound for execution: the
# adapter never invents OBO lifecycle transitions itself, and an unbound
# port fails closed with OBO_CONSUMPTION_PORT_UNBOUND before any worker
# claim or spawn. Called exactly once per execution with the raw grant
# bytes; may return None or an awaitable (a real OBO transport will be
# async). Normal return = confirmed success; any exception = ambiguous,
# which fails closed terminally without retry.
ConsumeGrantFn = Callable[[bytes], Any]
RecordTerminalFn = Callable[[bytes, str, str], None]


class NightShiftAdapter:
    """Minimal isolated execution adapter over one OBO grant."""

    def __init__(
        self,
        store: NightShiftStore,
        *,
        consume_grant: Optional[ConsumeGrantFn] = None,
        record_terminal: Optional[RecordTerminalFn] = None,
    ) -> None:
        self.store = store
        # Explicitly bound ports only — never defaulted, never faked,
        # never transported through a serialized payload.
        self._consume_grant = consume_grant
        self._record_terminal = record_terminal

    async def admit(
        self,
        *,
        grant_bytes: bytes,
        external_work_unit_ref: str,
        external_work_unit_revision: str,
    ) -> dict[str, Any]:
        """Validate the grant and create a RECEIVED execution row."""
        grant = validate_grant_bytes(grant_bytes)
        from services.night_shift.reservation_migration import PILOT_TASK_ID
        if grant["task_id"] == PILOT_TASK_ID:
            raise NightShiftContractError("PILOT_RESERVATION_REQUIRED")
        grant_id = grant_id_from_bytes(grant_bytes)
        if grant["external_work_unit_ref"] != external_work_unit_ref:
            raise NightShiftContractError("EXTERNAL_WORK_UNIT_REF_MISMATCH")
        if grant["external_work_unit_revision"] != external_work_unit_revision:
            raise NightShiftContractError("STALE_EXTERNAL_WORK_REVISION")
        try:
            row = await self.store.create_execution(
                execution_id=grant["execution_id"],
                task_id=grant["task_id"],
                grant_id=grant_id,
                grant_bytes=grant_bytes.decode("utf-8"),
                external_work_unit_ref=external_work_unit_ref,
                external_work_unit_revision=external_work_unit_revision,
            )
        except NightShiftStoreError as exc:
            if "GRANT_REPLAY" in str(exc):
                raise NightShiftContractError("GRANT_REPLAY") from exc
            if "EXECUTION_ID_REUSE" in str(exc):
                raise NightShiftContractError("EXECUTION_ID_REUSE") from exc
            raise NightShiftContractError("MAX_ACTIVE_NIGHT_TASKS") from exc
        return row

    async def reserve(
        self,
        *,
        request_key: str,
        task_id: str,
        external_work_unit_ref: str,
        external_work_unit_revision: str,
        ttl_seconds: int,
        pilot_id: Optional[str] = None,
        executor_class: str = "OPENCOMPANY",
        worker_class: str = "OPENCODE",
    ) -> dict[str, Any]:
        """Register one execution identity and stop in RECEIVED state."""
        return await self.store.reserve_execution(
            request_key=request_key,
            task_id=task_id,
            external_work_unit_ref=external_work_unit_ref,
            external_work_unit_revision=external_work_unit_revision,
            executor_class=executor_class,
            worker_class=worker_class,
            ttl_seconds=ttl_seconds,
            pilot_id=pilot_id,
        )

    async def bind_grant(self, execution_id: str, grant_bytes: bytes) -> dict[str, Any]:
        """Bind canonical grant bytes; this does not prove OBO issuance provenance."""
        return await self.store.bind_reservation(execution_id, grant_bytes)

    async def execute(
        self,
        *,
        execution_id: str,
        budget_seconds: int,
        worktree: str,
        agent: str,
        message: str,
        model: Optional[str] = None,
    ) -> dict[str, Any]:
        """Drive one execution to a sealed receipt.

        Ordering, all fail-closed: state re-entry guard → bound-port
        gate → ambiguity re-entry gate → PREPARED → Crash Window A
        marker (state stays PREPARED) → exactly one OBO consume →
        CONSUMPTION_CONFIRMED → Crash Window B claim → one OpenCode
        spawn.
        """
        row = await self.store.get_execution(execution_id)
        if row is None:
            raise NightShiftStoreError(f"execution not found: {execution_id}")
        if row["adapter_state"] not in {"RECEIVED", "PREPARED"}:
            # Re-entry onto a consumed/terminal execution fails closed.
            raise NightShiftContractError(
                f"GRANT_ALREADY_CONSUMED: {row['adapter_state']}"
            )

        # --- CRITICAL: unbound OBO consumption port fails closed BEFORE
        # any consumption attempt, worker claim, or spawn. No worker /
        # model / tool execution may occur unless authoritative OBO
        # consumption has positively completed. ---
        if self._consume_grant is None:
            return await self._fail(
                execution_id,
                status=FAILED_INFRASTRUCTURE,
                error=f"OBO_CONSUMPTION_PORT_UNBOUND: {execution_id}",
            )

        # --- Crash Window A re-entry: a prior attempt marker means the
        # outcome of an earlier consume is uncertain. Never consume a
        # second time, never confirm, never claim, never spawn. ---
        if row["consumption_attempted"]:
            raise NightShiftContractError(
                f"OBO_CONSUMPTION_AMBIGUOUS: {execution_id}"
            )

        # --- PREPARED ---
        row = await self._set_prepared(execution_id)

        # --- Crash Window A: durable marker BEFORE OBO consume; the
        # state REMAINS PREPARED until consumption is confirmed. ---
        try:
            row = await self.store.mark_consumption_attempted(execution_id)
        except NightShiftStoreError as exc:
            if "OBO_CONSUMPTION_AMBIGUOUS" in str(exc):
                raise NightShiftContractError(
                    f"OBO_CONSUMPTION_AMBIGUOUS: {execution_id}"
                ) from exc
            raise

        # --- OBO consume boundary: invoked exactly once. A normal
        # return (sync or awaitable) is a confirmed success; an
        # exception is ambiguous and fails closed terminally with
        # consumption_attempted durably true, never re-consumed. ---
        try:
            outcome = self._consume_grant(
                row["grant_bytes"].encode("utf-8")
            )
            if inspect.isawaitable(outcome):
                await outcome
        except Exception as exc:  # noqa: BLE001 — fail closed, never retry
            return await self._fail(
                execution_id,
                status=FAILED_INFRASTRUCTURE,
                error=f"OBO_CONSUME_FAILED: {exc}",
            )

        # --- Only a positively confirmed consume may advance the state. ---
        row = await self.store.mark_consumption_confirmed(execution_id)

        # --- Crash Window B: durable claim BEFORE spawn (accepts only
        # CONSUMPTION_CONFIRMED) ---
        await self.store.claim_worker(execution_id, pid=0)

        # --- Single OpenCode spawn (no retry / no resume / no relaunch) ---
        try:
            result = await run_opencode(
                budget_seconds=budget_seconds,
                worktree=worktree,
                agent=agent,
                message=message,
                model=model,
            )
        except NightShiftContractError as exc:
            return await self._fail(
                execution_id,
                status=FAILED_INFRASTRUCTURE,
                error=str(exc),
            )

        if result.timed_out or result.exit_code == 124:
            return await self._fail(
                execution_id,
                status=BUDGET_EXHAUSTED
                if result.timed_out
                else FAILED_INFRASTRUCTURE,
                error="OPENCODE_BUDGET_EXHAUSTED"
                if result.timed_out
                else f"OPENCODE_EXIT_{result.exit_code}",
            )
        if result.exit_code != 0:
            return await self._fail(
                execution_id,
                status=FAILED_INFRASTRUCTURE,
                error=f"OPENCODE_EXIT_{result.exit_code}: {result.stderr[:500]}",
            )

        result_payload = {
            "exit_code": result.exit_code,
            "stdout_digest": digest_of_stdout(result.stdout),
            "binary_sha256": result.binary_sha256,
        }
        row = await self.store.mark_terminal(
            execution_id,
            execution_status=EXECUTION_COMPLETED,
            result=result_payload,
        )
        return await self._seal(
            row,
            status=EXECUTION_COMPLETED,
            result=result_payload,
            stdout_digest=result_payload["stdout_digest"],
        )

    async def _set_prepared(self, execution_id: str) -> dict[str, Any]:
        return await mark_prepared(self.store, execution_id)

    async def _fail(
        self,
        execution_id: str,
        *,
        status: str,
        error: str,
    ) -> dict[str, Any]:
        row = await self.store.mark_terminal(
            execution_id,
            execution_status=status,
            error=error,
        )
        return await self._seal(
            row,
            status=status,
            result=None,
            stdout_digest=None,
        )

    async def _seal(
        self,
        row: dict[str, Any],
        *,
        status: str,
        result: Optional[dict],
        stdout_digest: Optional[str],
    ) -> dict[str, Any]:
        evidence: list[dict[str, str]] = []
        if status == EXECUTION_COMPLETED and stdout_digest:
            evidence.append(
                evidence_ref(
                    "EXECUTOR_RESULT",
                    f"opencompany://night-shift/{row['execution_id']}/result",
                    result or {},
                )
            )
            evidence.append(
                evidence_ref(
                    "OBO_NATIVE_EXECUTION_EVIDENCE",
                    f"opencompany://night-shift/{row['execution_id']}/native",
                    {
                        "task_id": row["task_id"],
                        "grant_id": row["grant_id"],
                        "execution_id": row["execution_id"],
                    },
                )
            )
        elif status == FAILED_INFRASTRUCTURE:
            evidence.append(
                evidence_ref(
                    "EXECUTOR_INFRASTRUCTURE",
                    f"opencompany://night-shift/{row['execution_id']}/infra",
                    {"error": row.get("error") or ""},
                )
            )
        elif status == CANCELLED:
            evidence.append(
                evidence_ref(
                    "EXECUTOR_CANCELLATION",
                    f"opencompany://night-shift/{row['execution_id']}/cancel",
                    {},
                )
            )
        elif status == BUDGET_EXHAUSTED:
            evidence.append(
                evidence_ref(
                    "EXECUTOR_BUDGET",
                    f"opencompany://night-shift/{row['execution_id']}/budget",
                    {},
                )
            )
            evidence.append(
                evidence_ref(
                    "OBO_NATIVE_EXECUTION_EVIDENCE",
                    f"opencompany://night-shift/{row['execution_id']}/native",
                    {
                        "task_id": row["task_id"],
                        "grant_id": row["grant_id"],
                        "execution_id": row["execution_id"],
                    },
                )
            )
        evidence = sort_evidence_refs(evidence)
        # Preserve a recorded TRUE authority-violation observation
        # verbatim — never hardcode or downgrade it to False.
        authority_violation = bool(row.get("authority_violation_detected"))
        receipt = {
            "format": "obo-execution-receipt-v1",
            "task_id": row["task_id"],
            "grant_id": row["grant_id"],
            "external_work_unit_ref": row["external_work_unit_ref"],
            "external_work_unit_revision": row["external_work_unit_revision"],
            "executor_class": EXECUTOR_CLASS,
            "execution_id": row["execution_id"],
            "execution_status": status,
            "attempt_count": max(1, row["attempt_count"]),
            "result_digest": stdout_digest if status == EXECUTION_COMPLETED else None,
            "evidence_refs": evidence,
            "authority_violation_detected": authority_violation,
        }
        receipt_bytes = canonical_receipt_bytes(receipt)
        digest = receipt_digest(receipt)
        sealed = await self.store.seal_receipt(
            execution_id=row["execution_id"],
            grant_id=row["grant_id"],
            receipt_json=receipt_bytes.decode("utf-8"),
            receipt_digest=digest,
        )
        if self._record_terminal is not None:
            try:
                self._record_terminal(
                    row["grant_bytes"].encode("utf-8"),
                    status,
                    digest,
                )
            except Exception:  # noqa: BLE001 — OBO terminal is best-effort here
                pass
        return {
            **sealed,
            "receipt": receipt,
            "adapter_state": "RECEIPT_SEALED",
            "execution_status": status,
            "result": result,
            "error": row.get("error"),
        }


async def mark_prepared(store: NightShiftStore, execution_id: str) -> dict[str, Any]:
    """Advance RECEIVED → PREPARED (idempotent soft transition)."""
    row = await store.get_execution(execution_id)
    if row is None:
        raise NightShiftStoreError(f"execution not found: {execution_id}")
    if row["adapter_state"] == "RECEIVED":
        # Reuse a dedicated soft write: consumption_attempted stays False.
        from services.night_shift.store import NightShiftExecution
        from sqlalchemy import update

        async with store.database.get_session() as session:
            await session.execute(
                update(NightShiftExecution)
                .where(NightShiftExecution.execution_id == execution_id)
                .values(adapter_state="PREPARED")
            )
            await session.commit()
        row = await store.get_execution(execution_id)
    if row is None or row["adapter_state"] not in ADAPTER_STATES:
        raise NightShiftContractError("ADAPTER_STATE_INVALID")
    return row


__all__ = [
    "NightShiftAdapter",
    "mark_prepared",
]
