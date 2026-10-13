"""Durable Night Shift execution + receipt tables.

Owns its own tables (MemoryToolStore pattern). Unique constraints on
``execution_id`` and ``grant_id`` make seal-once fail closed at the DB
boundary rather than relying on application checks alone.
"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import Column, DateTime, JSON, Text, update, delete
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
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

    async def migrate_reservation_schema(self) -> None:
        """Explicit operator-controlled migration; never called by normal flows."""
        engine = getattr(self.database, "engine", None)
        if engine is None:
            raise RuntimeError("Database is not initialized")
        async with engine.connect() as connection:
            names = set((await connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )).scalars().all())
        if not {"night_shift_executions", "night_shift_execution_receipts", "night_shift_active_slots"}.issubset(names):
            raise NightShiftStoreError("NIGHT_SHIFT_BASE_SCHEMA_INCOMPLETE")
        from services.night_shift.reservation_migration import apply_reservation_migration
        await apply_reservation_migration(engine)

    async def _require_reservation_schema(self) -> None:
        """Read-only guard that keeps un-migrated databases fail-closed."""
        try:
            async with self.database.engine.connect() as connection:
                names = set((await connection.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )).scalars().all())
                if not {
                    "night_shift_execution_id_registry", "night_shift_reservations",
                    "night_shift_pilot_bindings", "night_shift_reservation_schema",
                }.issubset(names):
                    raise NightShiftStoreError("NIGHT_SHIFT_RESERVATION_MIGRATION_REQUIRED")
                version = (await connection.exec_driver_sql(
                    "SELECT version FROM night_shift_reservation_schema"
                )).scalar_one_or_none()
                from services.night_shift.reservation_migration import (
                    EXPECTED_SCHEMA_FINGERPRINT,
                    reservation_schema_fingerprint,
                )
                fingerprint = await reservation_schema_fingerprint(connection)
                if version != 1 or fingerprint != EXPECTED_SCHEMA_FINGERPRINT:
                    raise NightShiftStoreError("NIGHT_SHIFT_RESERVATION_SCHEMA_GUARD_DRIFT")
        except SQLAlchemyError as exc:
            raise NightShiftStoreError("NIGHT_SHIFT_RESERVATION_MIGRATION_REQUIRED") from exc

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
        from services.night_shift.reservation_migration import PILOT_TASK_ID
        if task_id == PILOT_TASK_ID:
            raise NightShiftStoreError("PILOT_RESERVATION_REQUIRED")
        await self.ensure_schema()
        await self._require_reservation_schema()
        try:
            async with self.database.engine.connect() as connection:
                await connection.exec_driver_sql("BEGIN IMMEDIATE")
                await connection.exec_driver_sql(
                    "INSERT INTO night_shift_active_slots(slot_id,execution_id) VALUES (1,?)", (execution_id,)
                )
                await connection.exec_driver_sql(
                    "INSERT INTO night_shift_execution_id_registry(execution_id,origin,request_key) VALUES (?,'LEGACY',NULL)",
                    (execution_id,),
                )
                await connection.exec_driver_sql("""
                    INSERT INTO night_shift_executions
                    (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                     consumption_attempted,worker_claimed,external_work_unit_ref,
                     external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                    VALUES (?,?,?,?, 'ISSUED','RECEIVED',0,0,?,?,0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
                """, (execution_id, task_id, grant_id, grant_bytes, external_work_unit_ref, external_work_unit_revision))
                await connection.commit()
        except IntegrityError as exc:
            try:
                await connection.rollback()
            except Exception:
                pass
            message = str(exc).lower()
            async with self.database.engine.connect() as check:
                replay = (await check.exec_driver_sql(
                    "SELECT 1 FROM night_shift_executions WHERE grant_id=? LIMIT 1", (grant_id,)
                )).first()
                if replay is not None:
                    raise NightShiftStoreError("GRANT_REPLAY") from exc
                reused = (await check.exec_driver_sql(
                    "SELECT 1 FROM night_shift_execution_id_registry WHERE execution_id=? LIMIT 1",
                    (execution_id,),
                )).first()
                if reused is not None:
                    raise NightShiftStoreError("EXECUTION_ID_REUSE") from exc
            if "grant_id" in message or "grant" in message:
                raise NightShiftStoreError("GRANT_REPLAY") from exc
            if "execution_id" in message or "registry" in message:
                raise NightShiftStoreError("EXECUTION_ID_REUSE") from exc
            raise NightShiftStoreError("MAX_ACTIVE_NIGHT_TASKS") from exc
        row = await self.get_execution(execution_id)
        if row is None:
            raise NightShiftStoreError("EXECUTION_INSERT_READBACK_FAILED")
        return row

    async def reserve_execution(
        self, *, request_key: str, task_id: str, external_work_unit_ref: str,
        external_work_unit_revision: str, executor_class: str, worker_class: str,
        ttl_seconds: int, pilot_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Allocate one execution identity and stop at durable RECEIVED."""
        if not isinstance(request_key, str) or not request_key.strip() or len(request_key) > 256:
            raise NightShiftStoreError("REQUEST_KEY_INVALID")
        from services.night_shift.contracts import SHA256_RE
        if not isinstance(task_id, str) or not SHA256_RE.fullmatch(task_id):
            raise NightShiftStoreError("TASK_ID_MISMATCH")
        if not isinstance(external_work_unit_ref, str) or not external_work_unit_ref.strip() or len(external_work_unit_ref) > 256:
            raise NightShiftStoreError("WORK_UNIT_REF_INVALID")
        if not isinstance(external_work_unit_revision, str) or not external_work_unit_revision.strip() or len(external_work_unit_revision) > 256:
            raise NightShiftStoreError("WORK_UNIT_REVISION_INVALID")
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
            raise NightShiftStoreError("RESERVATION_TTL_INVALID")
        configured_ttl = os.environ.get("RESERVATION_TTL_SECONDS")
        if configured_ttl is None:
            raise NightShiftStoreError("RESERVATION_TTL_POLICY_MISSING")
        if not configured_ttl.isascii() or not configured_ttl.isdecimal():
            raise NightShiftStoreError("RESERVATION_TTL_POLICY_INVALID")
        try:
            approved_ttl = int(configured_ttl)
        except ValueError as exc:
            raise NightShiftStoreError("RESERVATION_TTL_POLICY_INVALID") from exc
        if approved_ttl <= 0:
            raise NightShiftStoreError("RESERVATION_TTL_POLICY_INVALID")
        if ttl_seconds != approved_ttl:
            raise NightShiftStoreError("RESERVATION_TTL_POLICY_MISMATCH")
        if executor_class != "OPENCOMPANY" or worker_class != "OPENCODE":
            raise NightShiftStoreError("RESERVATION_EXECUTOR_CLASS_INVALID")
        await self._require_reservation_schema()
        from services.night_shift.reservation_migration import (
            PILOT_ID, PILOT_REVISION, PILOT_TASK_ID, PILOT_WORK_UNIT_REF,
        )
        pilot_tuple = (pilot_id, task_id, external_work_unit_ref, external_work_unit_revision)
        is_pilot_identity = task_id == PILOT_TASK_ID or pilot_id == PILOT_ID
        if is_pilot_identity and pilot_tuple != (PILOT_ID, PILOT_TASK_ID, PILOT_WORK_UNIT_REF, PILOT_REVISION):
            raise NightShiftStoreError("PILOT_RESERVATION_IDENTITY_MISMATCH")
        async with self.database.engine.connect() as connection:
            await connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                existing = (await connection.exec_driver_sql(
                    "SELECT execution_id FROM night_shift_execution_id_registry WHERE request_key=?", (request_key,)
                )).first()
                if existing is not None:
                    raise NightShiftStoreError("REQUEST_KEY_ALREADY_REGISTERED_USE_READBACK")
                if pilot_id is not None:
                    binding = (await connection.exec_driver_sql("""
                        SELECT claimed_execution_id,blocked FROM night_shift_pilot_bindings
                        WHERE pilot_id=? AND task_id=? AND external_work_unit_ref=? AND external_work_unit_revision=?
                    """, (pilot_id, task_id, external_work_unit_ref, external_work_unit_revision))).first()
                    if binding is None or binding[0] is not None or binding[1] != 0:
                        raise NightShiftStoreError("PILOT_ALREADY_CLAIMED_OR_BLOCKED")
                execution_id = "nsr-" + secrets.token_hex(24)
                await connection.exec_driver_sql(
                    "INSERT INTO night_shift_active_slots(slot_id,execution_id) VALUES (1,?)", (execution_id,)
                )
                collision = (await connection.exec_driver_sql("""
                    SELECT 1 FROM night_shift_execution_id_registry WHERE execution_id=?
                    UNION ALL SELECT 1 FROM night_shift_executions WHERE execution_id=?
                    UNION ALL SELECT 1 FROM night_shift_execution_receipts WHERE execution_id=? LIMIT 1
                """, (execution_id, execution_id, execution_id))).first()
                if collision is not None:
                    raise NightShiftStoreError("EXECUTION_ID_COLLISION")
                await connection.exec_driver_sql(
                    "INSERT INTO night_shift_execution_id_registry(execution_id,origin,request_key) VALUES (?,'RESERVATION',?)",
                    (execution_id, request_key),
                )
                expiry = (await connection.exec_driver_sql(
                    "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now','+' || ? || ' seconds')", (ttl_seconds,)
                )).scalar_one()
                if pilot_id is not None:
                    claimed = await connection.exec_driver_sql("""
                        UPDATE night_shift_pilot_bindings SET claimed_execution_id=?,claimed_request_key=?,
                          claim_source='RESERVATION',claimed_at=CURRENT_TIMESTAMP
                        WHERE pilot_id=? AND task_id=? AND external_work_unit_ref=?
                          AND external_work_unit_revision=? AND claimed_execution_id IS NULL AND blocked=0
                    """, (execution_id, request_key, pilot_id, task_id, external_work_unit_ref, external_work_unit_revision))
                    if claimed.rowcount != 1:
                        raise NightShiftStoreError("PILOT_CLAIM_RACE")
                await connection.exec_driver_sql("""
                    INSERT INTO night_shift_reservations
                    (execution_id,request_key,task_id,external_work_unit_ref,external_work_unit_revision,
                     executor_class,worker_class,pilot_id,reservation_state,expires_at)
                    VALUES (?,?,?,?,?,?,?,?,'RECEIVED',?)
                """, (execution_id, request_key, task_id, external_work_unit_ref,
                      external_work_unit_revision, executor_class, worker_class, pilot_id, expiry))
                await connection.commit()
            except IntegrityError as exc:
                await connection.rollback()
                message = str(exc).lower()
                if "slot" in message:
                    raise NightShiftStoreError("MAX_ACTIVE_NIGHT_TASKS") from exc
                if "request_key" in message or "unique" in message:
                    raise NightShiftStoreError("RESERVATION_IDENTITY_ALREADY_USED") from exc
                raise NightShiftStoreError("RESERVATION_CONFLICT") from exc
            except Exception:
                await connection.rollback()
                raise
        result = await self._read_reservation(request_key)
        if result is None:
            raise NightShiftStoreError("RESERVATION_COMMIT_READBACK_FAILED")
        return result

    async def read_reservation_by_request_key(
        self, request_key: str, complete_expected_tuple: dict[str, Any]
    ) -> dict[str, Any]:
        """Read exact durable intent state without schema initialization."""
        row = await self._read_reservation(request_key)
        if row is None:
            raise NightShiftStoreError("RESERVATION_RECOVERY_UNRESOLVED")
        keys = ("task_id", "external_work_unit_ref", "external_work_unit_revision",
                "executor_class", "worker_class", "pilot_id")
        if set(complete_expected_tuple) != set(keys):
            raise NightShiftStoreError("RESERVATION_RECOVERY_EXPECTED_TUPLE_INCOMPLETE")
        if any(row.get(key) != complete_expected_tuple.get(key) for key in keys):
            raise NightShiftStoreError("RESERVATION_RECOVERY_IDENTITY_MISMATCH")
        if row["reservation_state"] == "BOUND":
            try:
                async with self.database.engine.connect() as connection:
                    execution = (await connection.exec_driver_sql(
                        "SELECT grant_id FROM night_shift_executions WHERE execution_id=?",
                        (row["execution_id"],),
                    )).first()
            except SQLAlchemyError as exc:
                raise NightShiftStoreError("RESERVATION_BINDING_READBACK_UNREADABLE") from exc
            if execution is None or execution[0] != row["grant_id"]:
                raise NightShiftStoreError("RESERVATION_BINDING_READBACK_INCONSISTENT")
        return row

    async def _read_reservation(self, request_key: str) -> Optional[dict[str, Any]]:
        try:
            async with self.database.engine.connect() as connection:
                rows = (await connection.exec_driver_sql(
                    "SELECT execution_id,request_key,task_id,external_work_unit_ref,external_work_unit_revision,"
                    "executor_class,worker_class,pilot_id,reservation_state,created_at,expires_at,bound_at,stale_at,grant_id "
                    "FROM night_shift_reservations WHERE request_key=?", (request_key,),
                )).mappings().all()
                if len(rows) > 1:
                    raise NightShiftStoreError("RESERVATION_RECOVERY_AMBIGUOUS")
                return dict(rows[0]) if rows else None
        except SQLAlchemyError as exc:
            raise NightShiftStoreError("RESERVATION_RECOVERY_UNREADABLE") from exc

    async def bind_reservation(self, execution_id: str, grant_bytes: bytes) -> dict[str, Any]:
        """Atomically bind canonical grant bytes to an existing reservation."""
        from services.night_shift.contracts import grant_id_from_bytes, validate_grant_bytes
        grant = validate_grant_bytes(grant_bytes)
        grant_id = grant_id_from_bytes(grant_bytes)
        await self._require_reservation_schema()
        async with self.database.engine.connect() as connection:
            await connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                reservation = (await connection.exec_driver_sql(
                    "SELECT * FROM night_shift_reservations WHERE execution_id=?", (execution_id,)
                )).mappings().first()
                if reservation is None:
                    raise NightShiftStoreError("RESERVATION_NOT_FOUND")
                expected = (reservation["task_id"], reservation["external_work_unit_ref"],
                            reservation["external_work_unit_revision"], reservation["executor_class"], execution_id)
                actual = (grant["task_id"], grant["external_work_unit_ref"],
                          grant["external_work_unit_revision"], grant["executor_class"], grant["execution_id"])
                if actual != expected:
                    raise NightShiftStoreError("GRANT_RESERVATION_BINDING_MISMATCH")
                if reservation["worker_class"] != "OPENCODE":
                    raise NightShiftStoreError("RESERVATION_WORKER_CLASS_INVALID")
                updated = await connection.exec_driver_sql("""
                    UPDATE night_shift_reservations SET reservation_state='BOUND',grant_id=?,bound_at=CURRENT_TIMESTAMP
                    WHERE execution_id=? AND reservation_state='RECEIVED' AND grant_id IS NULL
                      AND expires_at > strftime('%Y-%m-%dT%H:%M:%fZ','now')
                """, (grant_id, execution_id))
                if updated.rowcount != 1:
                    raise NightShiftStoreError("RESERVATION_NOT_BINDABLE")
                slot = (await connection.exec_driver_sql(
                    "SELECT execution_id FROM night_shift_active_slots WHERE slot_id=1 AND execution_id=?", (execution_id,)
                )).all()
                if len(slot) != 1:
                    raise NightShiftStoreError("RESERVATION_SLOT_OWNERSHIP_LOST")
                await connection.exec_driver_sql("""
                    INSERT INTO night_shift_executions
                    (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                     consumption_attempted,worker_claimed,external_work_unit_ref,
                     external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                    VALUES (?,?,?,?, 'ISSUED','RECEIVED',0,0,?,?,0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
                """, (execution_id, reservation["task_id"], grant_id, grant_bytes.decode("utf-8"),
                      reservation["external_work_unit_ref"], reservation["external_work_unit_revision"]))
                await connection.commit()
            except IntegrityError as exc:
                await connection.rollback()
                raise NightShiftStoreError("GRANT_BIND_CONFLICT") from exc
            except Exception:
                await connection.rollback()
                raise
        row = await self.get_execution(execution_id)
        if row is None:
            raise NightShiftStoreError("GRANT_BIND_READBACK_FAILED")
        return row

    async def expire_reservation(self, execution_id: str) -> None:
        """Stale only an expired unbound reservation and release its exact slot."""
        await self._require_reservation_schema()
        async with self.database.engine.connect() as connection:
            await connection.exec_driver_sql("BEGIN IMMEDIATE")
            changed = await connection.exec_driver_sql("""
                UPDATE night_shift_reservations SET reservation_state='STALE',stale_at=CURRENT_TIMESTAMP
                WHERE execution_id=? AND reservation_state='RECEIVED' AND grant_id IS NULL
                  AND expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now')
            """, (execution_id,))
            if changed.rowcount != 1:
                await connection.rollback()
                raise NightShiftStoreError("RESERVATION_NOT_EXPIRED_OR_ALREADY_BOUND")
            released = await connection.exec_driver_sql(
                "DELETE FROM night_shift_active_slots WHERE slot_id=1 AND execution_id=?", (execution_id,)
            )
            if released.rowcount != 1:
                await connection.rollback()
                raise NightShiftStoreError("RESERVATION_SLOT_OWNERSHIP_LOST")
            await connection.commit()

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
        await self._require_reservation_schema()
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
        await self._require_reservation_schema()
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
        await self._require_reservation_schema()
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
        await self._require_reservation_schema()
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
        await self._require_reservation_schema()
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
        await self._require_reservation_schema()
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
        async with self.database.engine.connect() as connection:
            count = (await connection.exec_driver_sql(
                "SELECT count(*) FROM night_shift_active_slots WHERE slot_id=1"
            )).scalar_one()
            return int(count or 0)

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
