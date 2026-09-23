"""Durable Night Shift execution + receipt tables.

Owns its own tables (MemoryToolStore pattern). Unique constraints on
``execution_id`` and ``grant_id`` make seal-once fail closed at the DB
boundary rather than relying on application checks alone.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import Column, DateTime, JSON, Text, update, delete
from sqlalchemy.exc import IntegrityError
from sqlmodel import Field, SQLModel

from core.logging import get_logger

logger = get_logger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class NightShiftExecution(SQLModel, table=True):
    """One OpenCompany attempt against one OBO grant."""

    __tablename__ = "night_shift_executions"

    execution_id: str = Field(primary_key=True, max_length=128)
    task_id: str = Field(index=True, max_length=64)
    grant_id: str = Field(unique=True, index=True, max_length=80)
    grant_bytes: str = Field(sa_column=Column(Text, nullable=False))
    grant_state: str = Field(default="ISSUED", max_length=32, index=True)
    # OpenCompany adapter lifecycle (RECEIVED .. RECEIPT_SEALED).
    adapter_state: str = Field(default="RECEIVED", max_length=32)
    # Crash Window A: durable consumption-attempt marker written before
    # any OBO consume call. Ambiguous post-request state fails closed.
    consumption_attempted: bool = Field(default=False)
    # Crash Window B: durable worker-launch claim written before spawn.
    worker_claimed: bool = Field(default=False)
    worker_pid: Optional[int] = Field(default=None)
    external_work_unit_ref: str = Field(max_length=256)
    external_work_unit_revision: str = Field(max_length=256)
    attempt_count: int = Field(default=0)
    result: Optional[dict] = Field(default=None, sa_column=Column(JSON))
    error: Optional[str] = Field(default=None, max_length=2000)
    execution_status: Optional[str] = Field(default=None, max_length=40)
    # Sticky-true authority-violation observation: recorded true, never
    # downgraded; preserved through terminalization into the sealed receipt.
    authority_violation_detected: bool = Field(default=False)
    created_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    updated_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class NightShiftActiveSlot(SQLModel, table=True):
    """Single durable active-task slot; uncertain ownership stays occupied."""

    __tablename__ = "night_shift_active_slots"
    slot_id: int = Field(primary_key=True)
    execution_id: str = Field(unique=True, max_length=128)


class NightShiftExecutionReceipt(SQLModel, table=True):
    """Sealed obo-execution-receipt-v1 for one execution (unique seal-once)."""

    __tablename__ = "night_shift_execution_receipts"

    id: int = Field(default=None, primary_key=True)
    execution_id: str = Field(
        unique=True,
        index=True,
        max_length=128,
    )
    grant_id: str = Field(
        unique=True,
        index=True,
        max_length=80,
    )
    receipt_json: str = Field(sa_column=Column(Text, nullable=False))
    receipt_digest: str = Field(max_length=80, index=True)
    sealed_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class NightShiftStoreError(RuntimeError):
    """Durable-store invariant violation (fails closed)."""


class NightShiftStore:
    """Transactional CRUD for Night Shift tables."""

    _schema_lock = asyncio.Lock()
    _initialized_engines: set[Any] = set()

    def __init__(self, database: Any) -> None:
        self.database = database

    async def ensure_schema(self) -> None:
        engine = getattr(self.database, "engine", None)
        if engine is None:
            raise RuntimeError("Database is not initialized")
        if engine in self._initialized_engines:
            return
        async with self._schema_lock:
            if engine in self._initialized_engines:
                return
            tables = (
                NightShiftExecution.__table__,
                NightShiftExecutionReceipt.__table__,
                NightShiftActiveSlot.__table__,
            )
            async with engine.begin() as connection:
                for table_obj in tables:
                    await connection.run_sync(
                        lambda sync_connection, table_obj=table_obj: table_obj.create(
                            sync_connection, checkfirst=True
                        )
                    )
            self._initialized_engines.add(engine)

    async def create_execution(
        self,
        *,
        execution_id: str,
        task_id: str,
        grant_id: str,
        grant_bytes: str,
        external_work_unit_ref: str,
        external_work_unit_revision: str,
    ) -> dict[str, Any]:
        await self.ensure_schema()
        async with self.database.get_session() as session:
            row = NightShiftExecution(
                execution_id=execution_id,
                task_id=task_id,
                grant_id=grant_id,
                grant_bytes=grant_bytes,
                external_work_unit_ref=external_work_unit_ref,
                external_work_unit_revision=external_work_unit_revision,
            )
            session.add(NightShiftActiveSlot(slot_id=1, execution_id=execution_id))
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                await session.rollback()
                from sqlmodel import select
                async with self.database.get_session() as check:
                    replay = await check.execute(select(NightShiftExecution.grant_id).where(NightShiftExecution.grant_id == grant_id))
                    if replay.scalar_one_or_none() is not None:
                        raise NightShiftStoreError("GRANT_REPLAY") from exc
                    reused = await check.get(NightShiftExecution, execution_id)
                    if reused is not None:
                        raise NightShiftStoreError("EXECUTION_ID_REUSE") from exc
                raise NightShiftStoreError("MAX_ACTIVE_NIGHT_TASKS") from exc
            return self._execution_dict(row)

    async def get_execution(self, execution_id: str) -> Optional[dict[str, Any]]:
        await self.ensure_schema()
        async with self.database.get_session() as session:
            row = await session.get(NightShiftExecution, execution_id)
            return self._execution_dict(row) if row else None

    async def mark_consumption_attempted(self, execution_id: str) -> dict[str, Any]:
        """Crash Window A boundary: persist BEFORE any OBO consume call.

        Persists ``consumption_attempted=True`` while ``adapter_state``
        stays exactly as it is (PREPARED on the real path). This marker
        never confirms consumption — only :meth:`mark_consumption_confirmed`
        may advance to ``CONSUMPTION_CONFIRMED``.
        """
        await self.ensure_schema()
        async with self.database.get_session() as session:
            result = await session.execute(
                update(NightShiftExecution)
                .where(
                    NightShiftExecution.execution_id == execution_id,
                    NightShiftExecution.adapter_state == "PREPARED",
                    NightShiftExecution.consumption_attempted.is_(False),
                )
                .values(consumption_attempted=True, updated_at=_utcnow())
            )
            if result.rowcount != 1:
                raise NightShiftStoreError(f"OBO_CONSUMPTION_AMBIGUOUS: {execution_id}")
            await session.commit()
        row = await self.get_execution(execution_id)
        if row is None:
            raise NightShiftStoreError(f"execution not found: {execution_id}")
        return row

    async def mark_consumption_confirmed(self, execution_id: str) -> dict[str, Any]:
        """Advance PREPARED → CONSUMPTION_CONFIRMED after a confirmed OBO consume.

        The ONLY seam that may write ``CONSUMPTION_CONFIRMED``. Requires
        the durable attempt marker, so confirmation can never precede the
        crash-window-A write.
        """
        await self.ensure_schema()
        async with self.database.get_session() as session:
            row = await session.get(NightShiftExecution, execution_id)
            if row is None:
                raise NightShiftStoreError(
                    f"execution not found: {execution_id}"
                )
            if row.adapter_state == "CONSUMPTION_CONFIRMED":
                # Idempotent soft transition.
                return self._execution_dict(row)
            if not row.consumption_attempted:
                raise NightShiftStoreError(
                    f"consumption not attempted before confirmation: {execution_id}"
                )
            if row.adapter_state != "PREPARED":
                raise NightShiftStoreError(
                    f"consumption confirmation requires PREPARED state: {execution_id}"
                )
            row.adapter_state = "CONSUMPTION_CONFIRMED"
            row.updated_at = _utcnow()
            session.add(row)
            await session.commit()
            return self._execution_dict(row)

    async def claim_worker(self, execution_id: str, pid: int) -> dict[str, Any]:
        """Crash Window B boundary: persist BEFORE spawning the worker.

        Accepts ONLY ``CONSUMPTION_CONFIRMED`` — a PREPARED row (with or
        without ``consumption_attempted``) must never claim a worker.
        """
        await self.ensure_schema()
        claim_failed = False
        async with self.database.get_session() as session:
            result = await session.execute(
                update(NightShiftExecution)
                .where(
                    NightShiftExecution.execution_id == execution_id,
                    NightShiftExecution.adapter_state == "CONSUMPTION_CONFIRMED",
                    NightShiftExecution.worker_claimed.is_(False),
                )
                .values(
                    worker_claimed=True,
                    worker_pid=pid,
                    adapter_state="WORKER_RUNNING",
                    updated_at=_utcnow(),
                )
            )
            if result.rowcount != 1:
                # The UPDATE is the sole ownership decision. A read after a
                # failed claim may classify the deterministic error, but can
                # never turn this attempt into a successful claim.
                await session.rollback()
                claim_failed = True
            else:
                await session.commit()

        if claim_failed:
            row = await self.get_execution(execution_id)
            if row is None:
                raise NightShiftStoreError(
                    f"execution not found: {execution_id}"
                )
            if row["worker_claimed"]:
                raise NightShiftStoreError(
                    f"SECOND_WORKER_START_AFTER_CONSUMPTION: {execution_id}"
                )
            if row["adapter_state"] != "CONSUMPTION_CONFIRMED":
                raise NightShiftStoreError(
                    f"consumption not confirmed before worker claim: {execution_id}"
                )
            raise NightShiftStoreError(
                f"WORKER_CLAIM_NOT_AVAILABLE: {execution_id}"
            )

        updated = await self.get_execution(execution_id)
        if updated is None:
            raise NightShiftStoreError(f"execution not found: {execution_id}")
        return updated

    async def record_authority_violation(self, execution_id: str) -> dict[str, Any]:
        """Durably record a TRUE authority-violation observation.

        Sticky-true: records only False→True, never True→False, so no
        code path can silently downgrade a recorded observation. Refused
        after a receipt is sealed (the sealed bytes are immutable, and a
        post-seal write would diverge from them).
        """
        await self.ensure_schema()
        async with self.database.get_session() as session:
            row = await session.get(NightShiftExecution, execution_id)
            if row is None:
                raise NightShiftStoreError(
                    f"execution not found: {execution_id}"
                )
            if row.adapter_state == "RECEIPT_SEALED":
                raise NightShiftStoreError(
                    f"RECEIPT_ALREADY_SEALED: {execution_id}"
                )
            if not row.authority_violation_detected:
                row.authority_violation_detected = True
                row.updated_at = _utcnow()
                session.add(row)
                await session.commit()
            return self._execution_dict(row)

    async def mark_terminal(
        self,
        execution_id: str,
        *,
        execution_status: str,
        result: Optional[dict] = None,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        await self.ensure_schema()
        async with self.database.get_session() as session:
            row = await session.get(NightShiftExecution, execution_id)
            if row is None:
                raise NightShiftStoreError(
                    f"execution not found: {execution_id}"
                )
            if row.adapter_state == "RECEIPT_SEALED":
                raise NightShiftStoreError(
                    f"RECEIPT_ALREADY_SEALED: {execution_id}"
                )
            row.adapter_state = "TERMINAL"
            row.execution_status = execution_status
            row.result = result
            row.error = error
            row.attempt_count = row.attempt_count + 1
            row.updated_at = _utcnow()
            session.add(row)
            await session.execute(
                delete(NightShiftActiveSlot).where(
                    NightShiftActiveSlot.execution_id == execution_id
                )
            )
            await session.commit()
            return self._execution_dict(row)

    async def seal_receipt(
        self,
        *,
        execution_id: str,
        grant_id: str,
        receipt_json: str,
        receipt_digest: str,
    ) -> dict[str, Any]:
        """Validate the frozen contract and seal once at the persistence boundary."""
        await self.ensure_schema()
        from services.night_shift.contracts import (
            NightShiftContractError,
            TAGGED_SHA256_RE,
            canonical_receipt_bytes,
            receipt_digest as digest_receipt,
            validate_receipt,
        )
        async with self.database.get_session() as session:
            existing = await session.get(NightShiftExecution, execution_id)
            if existing is None:
                raise NightShiftStoreError(
                    f"execution not found: {execution_id}"
                )
            if existing.adapter_state == "RECEIPT_SEALED":
                raise NightShiftStoreError(
                    f"RECEIPT_ALREADY_SEALED: {execution_id}"
                )
            if existing.adapter_state != "TERMINAL":
                raise NightShiftStoreError("RECEIPT_REQUIRES_TERMINAL_EXECUTION")
            try:
                receipt = json.loads(receipt_json)
                validated = validate_receipt(receipt)
                canonical = canonical_receipt_bytes(validated)
            except (ValueError, TypeError, NightShiftContractError, json.JSONDecodeError) as exc:
                raise NightShiftStoreError(f"RECEIPT_INVALID: {exc}") from exc
            if canonical.decode("utf-8") != receipt_json:
                raise NightShiftStoreError("RECEIPT_NONCANONICAL_BYTES")
            if digest_receipt(validated) != receipt_digest:
                raise NightShiftStoreError("RECEIPT_DIGEST_MISMATCH")
            for evidence in validated["evidence_refs"]:
                if (
                    not isinstance(evidence.get("ref"), str)
                    or not evidence["ref"].strip()
                    or not isinstance(evidence.get("digest"), str)
                    or not TAGGED_SHA256_RE.fullmatch(evidence["digest"])
                ):
                    raise NightShiftStoreError("RECEIPT_EVIDENCE_INVALID")
            expected = {
                "execution_id": existing.execution_id,
                "task_id": existing.task_id,
                "grant_id": existing.grant_id,
                "external_work_unit_ref": existing.external_work_unit_ref,
                "external_work_unit_revision": existing.external_work_unit_revision,
                "executor_class": "OPENCOMPANY",
                "execution_status": existing.execution_status,
                "attempt_count": max(1, existing.attempt_count),
                "authority_violation_detected": existing.authority_violation_detected,
            }
            if grant_id != existing.grant_id or any(validated.get(key) != value for key, value in expected.items()):
                raise NightShiftStoreError("RECEIPT_EXECUTION_BINDING_MISMATCH")
            expected_result_digest = (
                (existing.result or {}).get("stdout_digest")
                if existing.execution_status == "EXECUTION_COMPLETED"
                else None
            )
            if validated["result_digest"] != expected_result_digest:
                raise NightShiftStoreError("RECEIPT_RESULT_DIGEST_MISMATCH")
            row = NightShiftExecutionReceipt(
                execution_id=execution_id,
                grant_id=grant_id,
                receipt_json=receipt_json,
                receipt_digest=receipt_digest,
            )
            session.add(row)
            existing.adapter_state = "RECEIPT_SEALED"
            existing.updated_at = _utcnow()
            session.add(existing)
            await session.execute(delete(NightShiftActiveSlot).where(NightShiftActiveSlot.execution_id == execution_id))
            try:
                await session.commit()
            except IntegrityError as exc:
                await session.rollback()
                raise NightShiftStoreError("RECEIPT_ALREADY_SEALED") from exc
            return {
                "execution_id": execution_id,
                "grant_id": grant_id,
                "receipt_digest": receipt_digest,
            }

    async def get_receipt(self, execution_id: str) -> Optional[dict[str, Any]]:
        await self.ensure_schema()
        from sqlmodel import select

        async with self.database.get_session() as session:
            result = await session.execute(
                select(NightShiftExecutionReceipt).where(
                    NightShiftExecutionReceipt.execution_id == execution_id
                )
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return {
                "execution_id": row.execution_id,
                "grant_id": row.grant_id,
                "receipt": json.loads(row.receipt_json),
                "receipt_digest": row.receipt_digest,
            }

    async def count_active(self) -> int:
        """MAX_ACTIVE_NIGHT_TASKS admission gate."""
        await self.ensure_schema()
        from sqlmodel import func, select

        async with self.database.get_session() as session:
            result = await session.execute(
                select(func.count()).select_from(NightShiftExecution).where(
                    NightShiftExecution.adapter_state.in_(
                        [
                            "RECEIVED",
                            "PREPARED",
                            "CONSUMPTION_CONFIRMED",
                            "WORKER_RUNNING",
                        ]
                    )
                )
            )
            return int(result.scalar_one() or 0)

    async def count_prior_execution_ids(self, grant_id: str) -> set[str]:
        await self.ensure_schema()
        from sqlmodel import select

        async with self.database.get_session() as session:
            result = await session.execute(
                select(NightShiftExecution.execution_id).where(
                    NightShiftExecution.grant_id == grant_id
                )
            )
            return {str(row) for row in result.scalars().all()}

    @staticmethod
    def _execution_dict(row: NightShiftExecution) -> dict[str, Any]:
        return {
            "execution_id": row.execution_id,
            "task_id": row.task_id,
            "grant_id": row.grant_id,
            "grant_bytes": row.grant_bytes,
            "grant_state": row.grant_state,
            "adapter_state": row.adapter_state,
            "consumption_attempted": row.consumption_attempted,
            "worker_claimed": row.worker_claimed,
            "worker_pid": row.worker_pid,
            "external_work_unit_ref": row.external_work_unit_ref,
            "external_work_unit_revision": row.external_work_unit_revision,
            "attempt_count": row.attempt_count,
            "result": row.result,
            "error": row.error,
            "execution_status": row.execution_status,
            "authority_violation_detected": row.authority_violation_detected,
        }


__all__ = [
    "NightShiftExecution",
    "NightShiftExecutionReceipt",
    "NightShiftStore",
    "NightShiftStoreError",
]
