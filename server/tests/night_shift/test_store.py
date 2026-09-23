"""Durable Night Shift store: seal-once, crash markers, active admission."""

from __future__ import annotations

import importlib.util
import asyncio
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import update

from services.night_shift.adapter import mark_prepared
from services.night_shift.store import (
    NightShiftExecution,
    NightShiftStore,
    NightShiftStoreError,
)
from services.night_shift.contracts import (
    canonical_receipt_bytes,
    evidence_ref,
    receipt_digest,
)


@pytest.fixture
async def night_database():
    module_name = f"tests._real_night_shift_database_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        module_name,
        Path(__file__).resolve().parents[2] / "core" / "database.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)

    db_path = Path.cwd() / f".night-shift-{uuid.uuid4().hex}.db"
    database = module.Database(
        SimpleNamespace(
            database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
            database_echo=False,
            database_pool_size=5,
            database_max_overflow=5,
        )
    )
    await database.startup()
    try:
        yield database
    finally:
        await database.shutdown()
        sys.modules.pop(module_name, None)
        for candidate in (
            db_path,
            Path(f"{db_path}-wal"),
            Path(f"{db_path}-shm"),
        ):
            candidate.unlink(missing_ok=True)


async def _create(store: NightShiftStore, execution_id: str = "exec-1"):
    return await store.create_execution(
        execution_id=execution_id,
        task_id="a" * 64,
        grant_id="sha256:" + "b" * 64,
        grant_bytes="{}",
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )


async def _receipt_data(store: NightShiftStore, execution_id: str = "exec-1"):
    row = await store.get_execution(execution_id)
    if row["adapter_state"] != "TERMINAL":
        row = await store.mark_terminal(execution_id, execution_status="FAILED_INFRASTRUCTURE", error="failure")
    receipt = {
        "format": "obo-execution-receipt-v1",
        "task_id": row["task_id"],
        "grant_id": row["grant_id"],
        "external_work_unit_ref": row["external_work_unit_ref"],
        "external_work_unit_revision": row["external_work_unit_revision"],
        "executor_class": "OPENCOMPANY",
        "execution_id": row["execution_id"],
        "execution_status": row["execution_status"],
        "attempt_count": max(1, row["attempt_count"]),
        "result_digest": None,
        "evidence_refs": [evidence_ref("EXECUTOR_INFRASTRUCTURE", "test://failure", {"error": row["error"] or ""})],
        "authority_violation_detected": row["authority_violation_detected"],
    }
    raw = canonical_receipt_bytes(receipt).decode()
    return row, receipt, raw, receipt_digest(receipt)


async def _seal_valid(store: NightShiftStore, execution_id: str = "exec-1"):
    row, _receipt, raw, digest = await _receipt_data(store, execution_id)
    return await store.seal_receipt(execution_id=execution_id, grant_id=row["grant_id"], receipt_json=raw, receipt_digest=digest)


async def test_create_execution_starts_received(night_database):
    store = NightShiftStore(night_database)
    row = await _create(store)
    assert row["adapter_state"] == "RECEIVED"
    assert row["consumption_attempted"] is False
    assert row["worker_claimed"] is False
    assert row["authority_violation_detected"] is False


async def test_crash_window_a_marker_keeps_prepared_state(
    night_database,
):
    """consumption_attempted is durable while adapter_state stays PREPARED.

    The attempt marker must NEVER write CONSUMPTION_CONFIRMED — that is
    reserved for mark_consumption_confirmed() after a real OBO consume.
    """
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    row = await store.mark_consumption_attempted("exec-1")
    assert row["consumption_attempted"] is True
    assert row["adapter_state"] == "PREPARED"
    # Durability: a fresh read agrees with the write.
    reread = await store.get_execution("exec-1")
    assert reread is not None
    assert reread["consumption_attempted"] is True
    assert reread["adapter_state"] == "PREPARED"


async def test_crash_window_a_attempt_marker_idempotent_never_confirms(
    night_database,
):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    first = await store.mark_consumption_attempted("exec-1")
    # Second call (simulating a crash mid-consume) must not clear the
    # marker and must not promote the state to CONSUMPTION_CONFIRMED.
    with pytest.raises(NightShiftStoreError, match="OBO_CONSUMPTION_AMBIGUOUS"):
        await store.mark_consumption_attempted("exec-1")
    assert first["consumption_attempted"] is True
    assert first["adapter_state"] == "PREPARED"


async def test_atomic_consumption_claim_has_one_winner(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    outcomes = await asyncio.gather(
        store.mark_consumption_attempted("exec-1"),
        store.mark_consumption_attempted("exec-1"),
        return_exceptions=True,
    )
    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, NightShiftStoreError) for item in outcomes) == 1
    row = await store.get_execution("exec-1")
    assert row["consumption_attempted"] is True
    assert row["adapter_state"] == "PREPARED"


async def test_mark_consumption_confirmed_requires_attempt(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    with pytest.raises(
        NightShiftStoreError, match="consumption not attempted"
    ):
        await store.mark_consumption_confirmed("exec-1")


async def test_mark_consumption_confirmed_requires_prepared_state(
    night_database,
):
    store = NightShiftStore(night_database)
    await _create(store)
    # Deliberately seed corrupt state directly: the public claim method
    # correctly refuses to set consumption_attempted before PREPARED.
    async with night_database.get_session() as session:
        await session.execute(
            update(NightShiftExecution)
            .where(NightShiftExecution.execution_id == "exec-1")
            .values(consumption_attempted=True)
        )
        await session.commit()
    corrupt = await store.get_execution("exec-1")
    assert corrupt["adapter_state"] == "RECEIVED"
    assert corrupt["consumption_attempted"] is True
    with pytest.raises(
        NightShiftStoreError, match="requires PREPARED state"
    ):
        await store.mark_consumption_confirmed("exec-1")


async def test_mark_consumption_confirmed_advances_from_prepared(
    night_database,
):
    """OBO consume success precedes CONSUMPTION_CONFIRMED: the seam is the
    only writer of CONSUMPTION_CONFIRMED, and it requires the attempt."""
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    attempted = await store.mark_consumption_attempted("exec-1")
    assert attempted["adapter_state"] == "PREPARED"
    confirmed = await store.mark_consumption_confirmed("exec-1")
    assert confirmed["consumption_attempted"] is True
    assert confirmed["adapter_state"] == "CONSUMPTION_CONFIRMED"
    # Idempotent soft transition.
    again = await store.mark_consumption_confirmed("exec-1")
    assert again["adapter_state"] == "CONSUMPTION_CONFIRMED"


async def test_crash_window_b_requires_consumption_first(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    with pytest.raises(NightShiftStoreError, match="consumption not confirmed"):
        await store.claim_worker("exec-1", pid=42)


async def test_crash_window_b_rejects_prepared_attempted_unconfirmed(
    night_database,
):
    """claim_worker rejects PREPARED + consumption_attempted=true."""
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    row = await store.mark_consumption_attempted("exec-1")
    assert row["adapter_state"] == "PREPARED"
    assert row["consumption_attempted"] is True
    with pytest.raises(NightShiftStoreError, match="consumption not confirmed"):
        await store.claim_worker("exec-1", pid=42)
    final = await store.get_execution("exec-1")
    assert final is not None
    assert final["worker_claimed"] is False


async def test_crash_window_b_accepts_only_confirmed(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    await store.mark_consumption_attempted("exec-1")
    await store.mark_consumption_confirmed("exec-1")
    row = await store.claim_worker("exec-1", pid=42)
    assert row["worker_claimed"] is True
    assert row["adapter_state"] == "WORKER_RUNNING"


async def test_atomic_worker_claim_has_one_winner(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    await store.mark_consumption_attempted("exec-1")
    await store.mark_consumption_confirmed("exec-1")

    outcomes = await asyncio.wait_for(
        asyncio.gather(
            store.claim_worker("exec-1", pid=42),
            store.claim_worker("exec-1", pid=43),
            return_exceptions=True,
        ),
        timeout=5,
    )

    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, NightShiftStoreError) for item in outcomes) == 1
    row = await store.get_execution("exec-1")
    assert row is not None
    assert row["worker_claimed"] is True
    assert row["adapter_state"] == "WORKER_RUNNING"
    with pytest.raises(
        NightShiftStoreError,
        match="SECOND_WORKER_START_AFTER_CONSUMPTION",
    ):
        await store.claim_worker("exec-1", pid=44)


async def test_crash_window_b_single_claim_only(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await mark_prepared(store, "exec-1")
    await store.mark_consumption_attempted("exec-1")
    await store.mark_consumption_confirmed("exec-1")
    await store.claim_worker("exec-1", pid=42)
    with pytest.raises(
        NightShiftStoreError,
        match="SECOND_WORKER_START_AFTER_CONSUMPTION",
    ):
        await store.claim_worker("exec-1", pid=43)


async def test_seal_once_unique_constraints(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    await _seal_valid(store)
    with pytest.raises(NightShiftStoreError, match="RECEIPT_ALREADY_SEALED"):
        await store.seal_receipt(
            execution_id="exec-1",
            grant_id="sha256:" + "b" * 64,
            receipt_json="{}",
            receipt_digest="sha256:" + "d" * 64,
        )


async def test_seal_before_terminal_fails(night_database):
    store = NightShiftStore(night_database)
    row = await _create(store)
    receipt = {"bad": "receipt"}
    with pytest.raises(NightShiftStoreError, match="RECEIPT_REQUIRES_TERMINAL"):
        await store.seal_receipt(execution_id=row["execution_id"], grant_id=row["grant_id"], receipt_json="{}", receipt_digest="sha256:" + "c" * 64)


async def test_seal_rejects_wrong_binding_and_digest(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    row, receipt, raw, digest = await _receipt_data(store)
    wrong = dict(receipt, execution_id="other-execution")
    from services.night_shift.contracts import canonical_receipt_bytes
    wrong_raw = canonical_receipt_bytes(wrong).decode()
    from services.night_shift.contracts import receipt_digest as digest_receipt
    with pytest.raises(NightShiftStoreError, match="RECEIPT_EXECUTION_BINDING_MISMATCH"):
        await store.seal_receipt(execution_id=row["execution_id"], grant_id=row["grant_id"], receipt_json=wrong_raw, receipt_digest=digest_receipt(wrong))
    with pytest.raises(NightShiftStoreError, match="RECEIPT_DIGEST_MISMATCH"):
        await store.seal_receipt(execution_id=row["execution_id"], grant_id=row["grant_id"], receipt_json=raw, receipt_digest="sha256:" + "c" * 64)


async def test_get_receipt_roundtrip(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    row, canonical_receipt, receipt_json, expected_digest = await _receipt_data(store)
    sealed = await store.seal_receipt(
        execution_id=row["execution_id"],
        grant_id=row["grant_id"],
        receipt_json=receipt_json,
        receipt_digest=expected_digest,
    )
    receipt = await store.get_receipt("exec-1")
    assert receipt is not None
    assert receipt["receipt_digest"] == receipt_digest(canonical_receipt)
    assert receipt["receipt_digest"] == sealed["receipt_digest"]


async def test_mark_terminal_increments_attempt_count(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    row = await store.mark_terminal(
        "exec-1",
        execution_status="FAILED_INFRASTRUCTURE",
        error="boom",
    )
    assert row["attempt_count"] == 1
    assert row["adapter_state"] == "TERMINAL"
    assert row["execution_status"] == "FAILED_INFRASTRUCTURE"


async def test_active_admission_gate(night_database):
    store = NightShiftStore(night_database)
    assert await store.count_active() == 0
    await _create(store)
    assert await store.count_active() == 1
    await store.mark_terminal(
        "exec-1",
        execution_status="CANCELLED",
    )
    # TERMINAL is not active.
    assert await store.count_active() == 0


async def test_prior_execution_ids_per_grant(night_database):
    store = NightShiftStore(night_database)
    await _create(store, execution_id="exec-1")
    prior = await store.count_prior_execution_ids("sha256:" + "b" * 64)
    assert prior == {"exec-1"}


async def test_authority_violation_record_defaults_false(night_database):
    store = NightShiftStore(night_database)
    row = await _create(store)
    assert row["authority_violation_detected"] is False


async def test_authority_violation_survives_terminalization(
    night_database,
):
    """recorded true → mark_terminal → still true (never downgraded)."""
    store = NightShiftStore(night_database)
    await _create(store)
    recorded = await store.record_authority_violation("exec-1")
    assert recorded["authority_violation_detected"] is True
    # Sticky: a second record cannot downgrade or duplicate-fail.
    again = await store.record_authority_violation("exec-1")
    assert again["authority_violation_detected"] is True
    terminal = await store.mark_terminal(
        "exec-1",
        execution_status="FAILED_INFRASTRUCTURE",
        error="boom",
    )
    assert terminal["authority_violation_detected"] is True
    reread = await store.get_execution("exec-1")
    assert reread is not None
    assert reread["authority_violation_detected"] is True


async def test_record_authority_violation_refused_after_seal(
    night_database,
):
    """Post-seal recording would diverge from immutable sealed bytes."""
    store = NightShiftStore(night_database)
    await _create(store)
    await _seal_valid(store)
    with pytest.raises(NightShiftStoreError, match="RECEIPT_ALREADY_SEALED"):
        await store.record_authority_violation("exec-1")
