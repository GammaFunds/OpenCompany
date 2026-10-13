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
async def night_database(monkeypatch):
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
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
    await NightShiftStore(database).migrate_reservation_schema()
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

PILOT_RESERVATION = {
    "pilot_id": "HERMES-NS-V1-E2E-PILOT-001",
    "task_id": "f8af407322ddede91b63a7810676297f22e22e73b16568da8b65dfa775797e7d",
    "external_work_unit_ref": "hermes-ns-pilot-v1-001",
    "external_work_unit_revision": "r1",
    "executor_class": "OPENCOMPANY",
    "worker_class": "OPENCODE",
}


async def test_reservation_is_registration_only_and_recoverable(night_database):
    store = NightShiftStore(night_database)
    reserved = await store.reserve_execution(
        request_key="intent-001", **PILOT_RESERVATION, ttl_seconds=60
    )
    assert reserved["execution_id"] != PILOT_RESERVATION["task_id"]
    assert reserved["reservation_state"] == "RECEIVED"
    assert reserved["request_key"] == "intent-001"
    assert await store.count_active() == 1
    assert await store.get_execution(reserved["execution_id"]) is None
    async with night_database.engine.connect() as connection:
        rows = (await connection.exec_driver_sql(
            "SELECT execution_id FROM night_shift_active_slots WHERE slot_id=1"
        )).all()
        assert rows == [(reserved["execution_id"],)]
    recovered = await store.read_reservation_by_request_key(
        "intent-001", PILOT_RESERVATION
    )
    assert recovered == reserved
    async def forbidden_schema_init():
        raise AssertionError("read-only recovery called schema initialization")
    store.ensure_schema = forbidden_schema_init
    assert await store.read_reservation_by_request_key("intent-001", PILOT_RESERVATION) == reserved


async def test_registry_and_direct_insert_guards(night_database):
    store = NightShiftStore(night_database)
    await _create(store)
    async with night_database.engine.connect() as connection:
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_IMMUTABLE"):
            await connection.exec_driver_sql(
                "UPDATE night_shift_execution_id_registry SET origin='LEGACY' WHERE execution_id='exec-1'"
            )
        await connection.rollback()
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_IMMUTABLE"):
            await connection.exec_driver_sql(
                "DELETE FROM night_shift_execution_id_registry WHERE execution_id='exec-1'"
            )
        await connection.rollback()
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_OR_SLOT_REQUIRED"):
            await connection.exec_driver_sql("""
                INSERT INTO night_shift_executions
                (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                 consumption_attempted,worker_claimed,external_work_unit_ref,
                 external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                VALUES ('raw-id','x','g','{}','ISSUED','RECEIVED',0,0,'r','v',0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
            """)
        await connection.rollback()
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_REQUIRED"):
            await connection.exec_driver_sql("""
                INSERT INTO night_shift_execution_receipts
                (execution_id,grant_id,receipt_json,receipt_digest,sealed_at)
                VALUES ('raw-id','g','{}','d',CURRENT_TIMESTAMP)
            """)
        await connection.rollback()


async def test_replace_cannot_rewrite_immutable_reservation_history(night_database):
    store = NightShiftStore(night_database)
    reserved = await store.reserve_execution(
        request_key="replace-intent", **PILOT_RESERVATION, ttl_seconds=60
    )
    async with night_database.engine.connect() as connection:
        await connection.exec_driver_sql("PRAGMA recursive_triggers=OFF")
        pilot_before = (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_pilot_bindings WHERE pilot_id=?",
            (PILOT_RESERVATION["pilot_id"],),
        )).one()
        registry_before = (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_execution_id_registry WHERE execution_id=?",
            (reserved["execution_id"],),
        )).one()
        reservation_before = (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_reservations WHERE execution_id=?",
            (reserved["execution_id"],),
        )).one()

        with pytest.raises(Exception, match="PILOT_BINDING_IMMUTABLE"):
            await connection.exec_driver_sql("""
                INSERT OR REPLACE INTO night_shift_pilot_bindings
                (pilot_id,task_id,external_work_unit_ref,external_work_unit_revision,max_executions)
                VALUES (?,?,?,?,1)
            """, (PILOT_RESERVATION["pilot_id"], PILOT_RESERVATION["task_id"],
                  PILOT_RESERVATION["external_work_unit_ref"],
                  PILOT_RESERVATION["external_work_unit_revision"]))
        await connection.rollback()
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_IMMUTABLE"):
            await connection.exec_driver_sql("""
                INSERT OR REPLACE INTO night_shift_execution_id_registry
                (execution_id,origin,request_key) VALUES (?,'LEGACY','forged-key')
            """, (reserved["execution_id"],))
        await connection.rollback()
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_IMMUTABLE"):
            await connection.exec_driver_sql("""
                INSERT OR REPLACE INTO night_shift_execution_id_registry
                (execution_id,origin,request_key) VALUES ('forged-execution','RESERVATION',?)
            """, (reserved["request_key"],))
        await connection.rollback()
        with pytest.raises(Exception, match="RESERVATION_IMMUTABLE"):
            await connection.exec_driver_sql("""
                INSERT OR REPLACE INTO night_shift_reservations
                (execution_id,request_key,task_id,external_work_unit_ref,external_work_unit_revision,
                 executor_class,worker_class,pilot_id,reservation_state,expires_at,grant_id,bound_at)
                VALUES (?,? ,?,?,?,'OPENCOMPANY','OPENCODE',?,'BOUND',?,'forged-grant',CURRENT_TIMESTAMP)
            """, (reserved["execution_id"], reserved["request_key"],
                  reserved["task_id"], reserved["external_work_unit_ref"],
                  reserved["external_work_unit_revision"], reserved["pilot_id"],
                  reserved["expires_at"]))
        await connection.rollback()

        assert (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_pilot_bindings WHERE pilot_id=?",
            (PILOT_RESERVATION["pilot_id"],),
        )).one() == pilot_before
        assert (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_execution_id_registry WHERE execution_id=?",
            (reserved["execution_id"],),
        )).one() == registry_before
        assert (await connection.exec_driver_sql(
            "SELECT * FROM night_shift_reservations WHERE execution_id=?",
            (reserved["execution_id"],),
        )).one() == reservation_before


async def test_migration_and_admission_reject_same_name_noop_guard(night_database):
    store = NightShiftStore(night_database)
    async with night_database.engine.connect() as connection:
        await connection.exec_driver_sql("DROP TRIGGER ns_execution_registry_guard")
        await connection.exec_driver_sql("""
            CREATE TRIGGER ns_execution_registry_guard BEFORE INSERT ON night_shift_executions
            BEGIN SELECT 1; END
        """)
        await connection.commit()

    with pytest.raises(RuntimeError, match="RESERVATION_MIGRATION_GUARD_DRIFT"):
        await store.migrate_reservation_schema()
    with pytest.raises(NightShiftStoreError, match="NIGHT_SHIFT_RESERVATION_SCHEMA_GUARD_DRIFT"):
        await store.reserve_execution(
            request_key="drift-intent", **PILOT_RESERVATION, ttl_seconds=60
        )
    async with night_database.engine.connect() as connection:
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_reservations"
        )).scalar_one() == 0
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_active_slots"
        )).scalar_one() == 0


async def test_reservation_requires_the_approved_ttl_before_mutation(
    night_database, monkeypatch
):
    store = NightShiftStore(night_database)
    monkeypatch.delenv("RESERVATION_TTL_SECONDS")
    with pytest.raises(NightShiftStoreError, match="RESERVATION_TTL_POLICY_MISSING"):
        await store.reserve_execution(
            request_key="ttl-missing", **PILOT_RESERVATION, ttl_seconds=60
        )

    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "120")
    with pytest.raises(NightShiftStoreError, match="RESERVATION_TTL_POLICY_MISMATCH"):
        await store.reserve_execution(
            request_key="ttl-mismatch", **PILOT_RESERVATION, ttl_seconds=60
        )
    async with night_database.engine.connect() as connection:
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_reservations"
        )).scalar_one() == 0
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_execution_id_registry"
        )).scalar_one() == 0
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_active_slots"
        )).scalar_one() == 0
        claim = (await connection.exec_driver_sql(
            "SELECT claimed_execution_id FROM night_shift_pilot_bindings WHERE pilot_id=?",
            (PILOT_RESERVATION["pilot_id"],),
        )).scalar_one()
        assert claim is None

    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
    admitted = await store.reserve_execution(
        request_key="ttl-approved", **PILOT_RESERVATION, ttl_seconds=60
    )
    assert admitted["reservation_state"] == "RECEIVED"


async def test_raw_pilot_execution_insert_requires_bound_reservation(night_database):
    store = NightShiftStore(night_database)
    await store.ensure_schema()
    async with night_database.engine.connect() as connection:
        await connection.exec_driver_sql("BEGIN IMMEDIATE")
        await connection.exec_driver_sql(
            "INSERT INTO night_shift_active_slots(slot_id,execution_id) VALUES (1,'raw-pilot')"
        )
        await connection.exec_driver_sql(
            "INSERT INTO night_shift_execution_id_registry(execution_id,origin,request_key) VALUES ('raw-pilot','LEGACY',NULL)"
        )
        with pytest.raises(Exception, match="EXECUTION_ID_REGISTRY_OR_SLOT_REQUIRED"):
            await connection.exec_driver_sql("""
                INSERT INTO night_shift_executions
                (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                 consumption_attempted,worker_claimed,external_work_unit_ref,
                 external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                VALUES ('raw-pilot',?,'g','{}','ISSUED','RECEIVED',0,0,?, ?,0,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
            """, (PILOT_RESERVATION["task_id"], PILOT_RESERVATION["external_work_unit_ref"],
                  PILOT_RESERVATION["external_work_unit_revision"]))
        await connection.rollback()


async def test_duplicate_request_key_and_pilot_identity_fail_closed(night_database):
    store = NightShiftStore(night_database)
    await store.reserve_execution(
        request_key="intent-001", **PILOT_RESERVATION, ttl_seconds=60
    )
    with pytest.raises(NightShiftStoreError, match="REQUEST_KEY_ALREADY_REGISTERED"):
        await store.reserve_execution(
            request_key="intent-001", **PILOT_RESERVATION, ttl_seconds=60
        )
    for altered in (
        {**PILOT_RESERVATION, "pilot_id": None},
        {**PILOT_RESERVATION, "pilot_id": "other-pilot"},
        {**PILOT_RESERVATION, "external_work_unit_revision": "r2"},
    ):
        with pytest.raises(NightShiftStoreError, match="PILOT_RESERVATION_IDENTITY_MISMATCH"):
            await store.reserve_execution(
                request_key="other-intent", **altered, ttl_seconds=60
            )


async def test_expiry_stales_only_unbound_and_releases_owned_slot(night_database, monkeypatch):
    store = NightShiftStore(night_database)
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "1")
    row = await store.reserve_execution(
        request_key="intent-expire", **PILOT_RESERVATION, ttl_seconds=1
    )
    import asyncio
    await asyncio.sleep(1.2)
    await store.expire_reservation(row["execution_id"])
    recovered = await store.read_reservation_by_request_key(
        "intent-expire", PILOT_RESERVATION
    )
    assert recovered["reservation_state"] == "STALE"
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
    with pytest.raises(NightShiftStoreError, match="PILOT_ALREADY_CLAIMED_OR_BLOCKED"):
        await store.reserve_execution(
            request_key="intent-expire-retry", **PILOT_RESERVATION, ttl_seconds=60
        )
    async with night_database.engine.connect() as connection:
        slot = (await connection.exec_driver_sql(
            "SELECT execution_id FROM night_shift_active_slots WHERE slot_id=1"
        )).first()
        assert slot is None


async def test_begin_immediate_allows_at_most_one_competing_reservation(night_database):
    store = NightShiftStore(night_database)
    await store.ensure_schema()

    async def attempt(key, task):
        try:
            return await store.reserve_execution(
                request_key=key, task_id=task, external_work_unit_ref="repo://generic",
                external_work_unit_revision="rev-1", executor_class="OPENCOMPANY",
                worker_class="OPENCODE", ttl_seconds=60,
            )
        except NightShiftStoreError as exc:
            return exc

    results = await asyncio.gather(attempt("generic-a", "a" * 64), attempt("generic-b", "b" * 64))
    assert sum(isinstance(result, dict) for result in results) == 1
    async with night_database.engine.connect() as connection:
        assert (await connection.exec_driver_sql(
            "SELECT count(*) FROM night_shift_reservations"
        )).scalar_one() == 1


async def test_legacy_admission_and_reservation_share_immediate_write_boundary(night_database):
    store = NightShiftStore(night_database)
    await store.ensure_schema()

    async def legacy():
        try:
            await store.create_execution(
                execution_id="legacy-race", task_id="d" * 64,
                grant_id="sha256:" + "e" * 64, grant_bytes="{}",
                external_work_unit_ref="repo://legacy", external_work_unit_revision="rev-1",
            )
            return "legacy"
        except NightShiftStoreError:
            return "blocked"

    async def reserve():
        try:
            await store.reserve_execution(
                request_key="reserve-race", task_id="f" * 64,
                external_work_unit_ref="repo://reserved", external_work_unit_revision="rev-1",
                executor_class="OPENCOMPANY", worker_class="OPENCODE", ttl_seconds=60,
            )
            return "reservation"
        except NightShiftStoreError:
            return "blocked"

    winners = [result for result in await asyncio.gather(legacy(), reserve()) if result != "blocked"]
    assert len(winners) == 1
    assert await store.count_active() == 1


async def test_bind_grant_is_atomic_and_keeps_reservation_slot(night_database):
    store = NightShiftStore(night_database)
    reserved = await store.reserve_execution(
        request_key="intent-bind", **PILOT_RESERVATION, ttl_seconds=60
    )
    grant = {
        "format": "obo-execution-grant-v1",
        "task_kind": "REPOSITORY_CODE_TASK",
        "task_id": PILOT_RESERVATION["task_id"],
        "external_work_unit_ref": PILOT_RESERVATION["external_work_unit_ref"],
        "external_work_unit_revision": PILOT_RESERVATION["external_work_unit_revision"],
        "executor_class": "OPENCOMPANY",
        "execution_id": reserved["execution_id"],
        "fresh_admission_required": True,
        "single_use": True,
        "replayable_after_terminal_state": False,
    }
    from services.night_shift.contracts import canonical_json_bytes
    bound = await store.bind_reservation(reserved["execution_id"], canonical_json_bytes(grant))
    assert bound["grant_state"] == "ISSUED"
    assert bound["adapter_state"] == "RECEIVED"
    assert bound["consumption_attempted"] is False
    assert bound["worker_claimed"] is False
    async with night_database.engine.connect() as connection:
        slot = (await connection.exec_driver_sql(
            "SELECT execution_id FROM night_shift_active_slots WHERE slot_id=1"
        )).one()
        assert slot[0] == reserved["execution_id"]
    recovered = await store.read_reservation_by_request_key(
        "intent-bind", PILOT_RESERVATION
    )
    assert recovered["reservation_state"] == "BOUND"
    assert recovered["grant_id"] == bound["grant_id"]
    with pytest.raises(NightShiftStoreError, match="RESERVATION_NOT_BINDABLE"):
        await store.bind_reservation(reserved["execution_id"], canonical_json_bytes(grant))
    await store.mark_terminal(
        reserved["execution_id"], execution_status="CANCELLED", error="synthetic test"
    )
    assert await store.count_active() == 0


async def test_grant_mismatch_rolls_back_binding_without_partial_execution(night_database):
    store = NightShiftStore(night_database)
    reserved = await store.reserve_execution(
        request_key="intent-mismatch", **PILOT_RESERVATION, ttl_seconds=60
    )
    from services.night_shift.contracts import canonical_json_bytes
    grant = {
        "format": "obo-execution-grant-v1", "task_kind": "REPOSITORY_CODE_TASK",
        "task_id": PILOT_RESERVATION["task_id"],
        "external_work_unit_ref": "repo://wrong",
        "external_work_unit_revision": PILOT_RESERVATION["external_work_unit_revision"],
        "executor_class": "OPENCOMPANY", "execution_id": reserved["execution_id"],
        "fresh_admission_required": True, "single_use": True,
        "replayable_after_terminal_state": False,
    }
    with pytest.raises(NightShiftStoreError, match="GRANT_RESERVATION_BINDING_MISMATCH"):
        await store.bind_reservation(reserved["execution_id"], canonical_json_bytes(grant))
    assert await store.get_execution(reserved["execution_id"]) is None
    recovered = await store.read_reservation_by_request_key(
        "intent-mismatch", PILOT_RESERVATION
    )
    assert recovered["reservation_state"] == "RECEIVED"


async def test_explicit_migration_backfills_execution_and_receipt_ids(tmp_path, monkeypatch):
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
    module_name = f"tests._night_shift_migration_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        module_name, Path(__file__).resolve().parents[2] / "core" / "database.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    db_path = tmp_path / "night-shift-history.sqlite"
    database = module.Database(SimpleNamespace(
        database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}", database_echo=False,
        database_pool_size=5, database_max_overflow=5,
    ))
    await database.startup()
    try:
        async with database.engine.connect() as connection:
            await connection.exec_driver_sql("""
                INSERT INTO night_shift_executions
                (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                 consumption_attempted,worker_claimed,external_work_unit_ref,
                 external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                VALUES ('historical-exec','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                  'grant-old','{}','ISSUED','RECEIPT_SEALED',0,0,'repo://old','rev-old',1,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
            """)
            await connection.exec_driver_sql("""
                INSERT INTO night_shift_execution_receipts
                (execution_id,grant_id,receipt_json,receipt_digest,sealed_at)
                VALUES ('receipt-only-id','grant-only','{}','digest-only',CURRENT_TIMESTAMP)
            """)
            for execution_id, grant_id in (("pilot-old-1", "pilot-grant-1"), ("pilot-old-2", "pilot-grant-2")):
                await connection.exec_driver_sql("""
                    INSERT INTO night_shift_executions
                    (execution_id,task_id,grant_id,grant_bytes,grant_state,adapter_state,
                     consumption_attempted,worker_claimed,external_work_unit_ref,
                     external_work_unit_revision,attempt_count,authority_violation_detected,created_at,updated_at)
                    VALUES (?,? ,?,'{}','ISSUED','RECEIPT_SEALED',0,0,?,?,1,0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
                """, (execution_id, PILOT_RESERVATION["task_id"], grant_id,
                      PILOT_RESERVATION["external_work_unit_ref"],
                      PILOT_RESERVATION["external_work_unit_revision"]))
            await connection.commit()
        store = NightShiftStore(database)
        await store.migrate_reservation_schema()
        await store.migrate_reservation_schema()
        async with database.engine.connect() as connection:
            identities = set((await connection.exec_driver_sql(
                "SELECT execution_id FROM night_shift_execution_id_registry"
            )).scalars().all())
        assert {"historical-exec", "receipt-only-id"}.issubset(identities)
        async with database.engine.connect() as connection:
            blocked = (await connection.exec_driver_sql(
                "SELECT blocked FROM night_shift_pilot_bindings WHERE pilot_id=?",
                (PILOT_RESERVATION["pilot_id"],),
            )).scalar_one()
        assert blocked == 1
        with pytest.raises(NightShiftStoreError, match="PILOT_ALREADY_CLAIMED_OR_BLOCKED"):
            await store.reserve_execution(
                request_key="blocked-by-history", **PILOT_RESERVATION, ttl_seconds=60
            )
        for execution_id, grant_id in (("historical-exec", "new-grant"), ("receipt-only-id", "new-grant-2")):
            with pytest.raises(NightShiftStoreError, match="EXECUTION_ID_REUSE"):
                await store.create_execution(
                    execution_id=execution_id, task_id="c" * 64, grant_id=grant_id,
                    grant_bytes="{}", external_work_unit_ref="repo://new",
                    external_work_unit_revision="rev-new",
                )
    finally:
        await database.shutdown()
        sys.modules.pop(module_name, None)


async def test_read_recovery_does_not_initialize_unmigrated_database(tmp_path):
    module_name = f"tests._night_shift_readonly_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        module_name, Path(__file__).resolve().parents[2] / "core" / "database.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    database = module.Database(SimpleNamespace(
        database_url=f"sqlite+aiosqlite:///{(tmp_path / 'readonly.sqlite').as_posix()}",
        database_echo=False, database_pool_size=5, database_max_overflow=5,
    ))
    await database.startup()
    try:
        store = NightShiftStore(database)
        with pytest.raises(NightShiftStoreError, match="RESERVATION_RECOVERY_UNREADABLE"):
            await store.read_reservation_by_request_key("missing", PILOT_RESERVATION)
        async with database.engine.connect() as connection:
            names = set((await connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )).scalars().all())
        assert "night_shift_reservations" not in names
        assert "night_shift_reservation_schema" not in names
    finally:
        await database.shutdown()
        sys.modules.pop(module_name, None)
