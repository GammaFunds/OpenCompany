"""Adapter crash-window ordering and no-retry invariants."""

from __future__ import annotations

import importlib.util
import asyncio
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.night_shift.contracts import (
    NightShiftContractError,
    canonical_json_bytes,
    validate_grant_bytes,
    grant_id_from_bytes,
)
from services.night_shift.store import (
    NightShiftStore,
    NightShiftStoreError,
)
from services.night_shift.adapter import (
    NightShiftAdapter,
    mark_prepared,
)


def _grant_dict(execution_id: str = "exec-1") -> dict:
    return {
        "format": "obo-execution-grant-v1",
        "task_kind": "REPOSITORY_CODE_TASK",
        "task_id": "a" * 64,
        "external_work_unit_ref": "repo://example",
        "external_work_unit_revision": "rev-1",
        "executor_class": "OPENCOMPANY",
        "execution_id": execution_id,
        "fresh_admission_required": True,
        "single_use": True,
        "replayable_after_terminal_state": False,
    }


def _grant_bytes(execution_id: str = "exec-1") -> bytes:
    return canonical_json_bytes(_grant_dict(execution_id))


def _ok_consume(grant_bytes: bytes) -> None:
    """A bound OBO consumption port that confirms success."""


async def _run_ok(**kwargs) -> SimpleNamespace:
    return SimpleNamespace(
        exit_code=0,
        stdout="{}",
        stderr="",
        timed_out=False,
        binary_path="/home/miko/.opencode/bin/opencode",
        binary_sha256="x" * 64,
    )


@pytest.fixture
async def night_database(monkeypatch):
    monkeypatch.setenv("RESERVATION_TTL_SECONDS", "60")
    module_name = f"tests._real_night_shift_adapter_db_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(
        module_name,
        Path(__file__).resolve().parents[2] / "core" / "database.py",
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)

    db_path = Path.cwd() / f".night-shift-adapter-{uuid.uuid4().hex}.db"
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


async def _admit(store: NightShiftStore) -> dict:
    return await NightShiftAdapter(store).admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )


async def test_admit_validates_grant_and_revision(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )
    assert row["adapter_state"] == "RECEIVED"
    assert row["grant_id"] == grant_id_from_bytes(_grant_bytes())
    assert row["execution_id"] == _grant_dict()["execution_id"]


async def test_admit_rejects_pilot_task_before_and_after_reservation(night_database):
    from services.night_shift.reservation_migration import (
        PILOT_ID, PILOT_REVISION, PILOT_TASK_ID, PILOT_WORK_UNIT_REF,
    )
    pilot_grant = _grant_dict("pilot-exec")
    pilot_grant.update({
        "task_id": PILOT_TASK_ID,
        "external_work_unit_ref": PILOT_WORK_UNIT_REF,
        "external_work_unit_revision": PILOT_REVISION,
    })
    adapter = NightShiftAdapter(NightShiftStore(night_database))
    with pytest.raises(NightShiftContractError, match="PILOT_RESERVATION_REQUIRED"):
        await adapter.admit(
            grant_bytes=canonical_json_bytes(pilot_grant),
            external_work_unit_ref=PILOT_WORK_UNIT_REF,
            external_work_unit_revision=PILOT_REVISION,
        )
    await adapter.reserve(
        request_key="pilot-intent", task_id=PILOT_TASK_ID,
        external_work_unit_ref=PILOT_WORK_UNIT_REF,
        external_work_unit_revision=PILOT_REVISION, pilot_id=PILOT_ID,
        ttl_seconds=60,
    )
    with pytest.raises(NightShiftContractError, match="PILOT_RESERVATION_REQUIRED"):
        await adapter.admit(
            grant_bytes=canonical_json_bytes(pilot_grant),
            external_work_unit_ref=PILOT_WORK_UNIT_REF,
            external_work_unit_revision=PILOT_REVISION,
        )


async def test_admit_replayed_grant_fails_closed(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    await adapter.admit(grant_bytes=_grant_bytes(), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")
    with pytest.raises(NightShiftContractError, match="GRANT_REPLAY"):
        await adapter.admit(grant_bytes=_grant_bytes(), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")


async def test_admit_replayed_grant_after_terminal_fails_closed(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(grant_bytes=_grant_bytes(), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")
    await store.mark_terminal(row["execution_id"], execution_status="CANCELLED")
    with pytest.raises(NightShiftContractError, match="GRANT_REPLAY"):
        await adapter.admit(grant_bytes=_grant_bytes(), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")


async def test_duplicate_execution_id_fails_closed(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    await adapter.admit(grant_bytes=_grant_bytes(), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")
    second_grant = _grant_dict()
    second_grant["external_work_unit_revision"] = "rev-2"
    second_grant["execution_id"] = "exec-1"
    second_bytes = canonical_json_bytes(second_grant)
    with pytest.raises(NightShiftContractError, match="EXECUTION_ID_REUSE"):
        await adapter.admit(grant_bytes=second_bytes, external_work_unit_ref="repo://example", external_work_unit_revision="rev-2")


async def test_concurrent_admissions_acquire_one_active_slot(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    async def admit(execution_id):
        return await adapter.admit(grant_bytes=_grant_bytes(execution_id), external_work_unit_ref="repo://example", external_work_unit_revision="rev-1")
    outcomes = await asyncio.gather(admit("exec-a"), admit("exec-b"), return_exceptions=True)
    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, NightShiftContractError) for item in outcomes) == 1


async def test_admit_stale_revision_fails_closed(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    with pytest.raises(
        NightShiftContractError, match="STALE_EXTERNAL_WORK_REVISION"
    ):
        await adapter.admit(
            grant_bytes=_grant_bytes(),
            external_work_unit_ref="repo://example",
            external_work_unit_revision="rev-OLD",
        )


async def test_admit_wrong_ref_fails_closed(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    with pytest.raises(
        NightShiftContractError, match="EXTERNAL_WORK_UNIT_REF_MISMATCH"
    ):
        await adapter.admit(
            grant_bytes=_grant_bytes(),
            external_work_unit_ref="repo://other",
            external_work_unit_revision="rev-1",
        )


async def test_max_active_gate_blocks_second_execution(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )
    with pytest.raises(NightShiftContractError, match="MAX_ACTIVE_NIGHT_TASKS|GRANT_REPLAY"):
        await adapter.admit(
            grant_bytes=_grant_bytes(),
            external_work_unit_ref="repo://example",
            external_work_unit_revision="rev-1",
        )


async def test_mark_prepared_is_idempotent(night_database):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )
    first = await mark_prepared(store, row["execution_id"])
    second = await mark_prepared(store, row["execution_id"])
    assert first["adapter_state"] == "PREPARED"
    assert second["adapter_state"] == "PREPARED"


async def test_execute_orders_consumption_before_worker_claim(
    night_database, monkeypatch
):
    """Causal chain: attempt marker (PREPARED) → consume → CONFIRMED →
    claim → spawn, in exactly that order."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    seen: dict = {}
    events: list[str] = []

    async def fake_consume(grant_bytes: bytes) -> None:
        # DURING the OBO consume: durable attempt marker already true,
        # state still PREPARED (never yet CONSUMPTION_CONFIRMED), and no
        # worker claim exists.
        mid = await store.get_execution(row["execution_id"])
        assert mid is not None
        assert mid["consumption_attempted"] is True
        assert mid["adapter_state"] == "PREPARED"
        assert mid["worker_claimed"] is False
        seen["consumed"] = True
        seen["grant_bytes"] = grant_bytes
        events.append("consume")

    orig_confirm = store.mark_consumption_confirmed

    async def spy_confirm(execution_id: str):
        out = await orig_confirm(execution_id)
        events.append(f"confirm:{out['adapter_state']}")
        return out

    monkeypatch.setattr(store, "mark_consumption_confirmed", spy_confirm)

    orig_claim = store.claim_worker

    async def spy_claim(execution_id: str, pid: int):
        out = await orig_claim(execution_id, pid)
        events.append(f"claim:{out['adapter_state']}")
        return out

    monkeypatch.setattr(store, "claim_worker", spy_claim)

    async def fake_run_opencode(**kwargs):
        events.append("spawn")
        return await _run_ok(**kwargs)

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )
    adapter = NightShiftAdapter(store, consume_grant=fake_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert seen.get("consumed") is True
    assert seen.get("grant_bytes") == _grant_bytes()
    # OBO consume success precedes CONSUMPTION_CONFIRMED; the worker is
    # claimed only after confirmation; spawn only after the claim.
    assert events == [
        "consume",
        "confirm:CONSUMPTION_CONFIRMED",
        "claim:WORKER_RUNNING",
        "spawn",
    ]
    final = await store.get_execution(row["execution_id"])
    assert final["consumption_attempted"] is True
    assert final["adapter_state"] == "RECEIPT_SEALED"
    assert result["execution_status"] == "EXECUTION_COMPLETED"
    assert row["execution_id"] == _grant_dict()["execution_id"]
    assert result["receipt"]["execution_id"] == _grant_dict()["execution_id"]
    assert result["receipt"]["authority_violation_detected"] is False


async def test_concurrent_execute_consumption_has_one_caller(night_database, monkeypatch):
    store = NightShiftStore(night_database)
    row = await _admit(store)
    entered = asyncio.Event()
    release = asyncio.Event()
    consumes = 0

    async def consume(_grant_bytes):
        nonlocal consumes
        consumes += 1
        entered.set()
        await release.wait()

    monkeypatch.setattr("services.night_shift.adapter.run_opencode", _run_ok)
    adapter = NightShiftAdapter(store, consume_grant=consume)
    kwargs = dict(execution_id=row["execution_id"], budget_seconds=5, worktree="/tmp", agent="general", message="hello")
    first = asyncio.create_task(adapter.execute(**kwargs))
    await entered.wait()
    with pytest.raises(NightShiftContractError, match="OBO_CONSUMPTION_AMBIGUOUS"):
        await adapter.execute(**kwargs)
    release.set()
    result = await first
    assert consumes == 1
    assert result["receipt"]["execution_id"] == _grant_dict()["execution_id"]


async def test_unbound_port_never_calls_run_opencode(
    night_database, monkeypatch
):
    """An unbound OBO consumption port never reaches run_opencode."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    spawn = {"called": False}

    async def fake_run_opencode(**kwargs):
        spawn["called"] = True
        raise AssertionError("must not spawn without OBO consumption port")

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )

    # consume_grant deliberately UNBOUND.
    adapter = NightShiftAdapter(store)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert spawn["called"] is False
    assert result["execution_status"] == "FAILED_INFRASTRUCTURE"
    assert "OBO_CONSUMPTION_PORT_UNBOUND" in (result.get("error") or "")


async def test_unbound_port_never_creates_worker_claim(
    night_database, monkeypatch
):
    """An unbound OBO consumption port never claims a worker and never
    records an OBO consumption attempt — it fails closed terminally."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    spawn = {"called": False}

    async def fake_run_opencode(**kwargs):
        spawn["called"] = True
        raise AssertionError("must not spawn without OBO consumption port")

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )

    adapter = NightShiftAdapter(store)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "FAILED_INFRASTRUCTURE"
    final = await store.get_execution(row["execution_id"])
    assert final is not None
    assert final["worker_claimed"] is False
    assert final["consumption_attempted"] is False
    assert final["adapter_state"] == "RECEIPT_SEALED"
    assert spawn["called"] is False
    receipt = await store.get_receipt(row["execution_id"])
    assert receipt is not None
    assert receipt["receipt"]["execution_status"] == "FAILED_INFRASTRUCTURE"


async def test_reentry_after_consumption_fails_closed(
    night_database, monkeypatch
):
    """A prior attempt marker (crash/uncertainty) never triggers a second
    OBO consume, never reaches CONSUMPTION_CONFIRMED, never claims, and
    never spawns — it fails closed terminally."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    consume_calls = {"n": 0}

    def counting_consume(grant_bytes: bytes) -> None:
        consume_calls["n"] += 1

    confirm_calls = {"n": 0}
    orig_confirm = store.mark_consumption_confirmed

    async def spy_confirm(execution_id: str):
        confirm_calls["n"] += 1
        return await orig_confirm(execution_id)

    monkeypatch.setattr(store, "mark_consumption_confirmed", spy_confirm)

    spawn = {"called": False}

    async def fake_run_opencode(**kwargs):
        spawn["called"] = True
        raise AssertionError("must not spawn after ambiguous consumption")

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )

    # Simulate a crash after the durable attempt marker was written
    # (PREPARED + consumption_attempted=true), consume outcome unknown.
    await mark_prepared(store, row["execution_id"])
    await store.mark_consumption_attempted(row["execution_id"])

    adapter = NightShiftAdapter(store, consume_grant=counting_consume)
    with pytest.raises(NightShiftContractError, match="OBO_CONSUMPTION_AMBIGUOUS"):
        await adapter.execute(
            execution_id=row["execution_id"],
            budget_seconds=5,
            worktree="/tmp",
            agent="general",
            message="hello",
        )
    assert consume_calls["n"] == 0
    assert confirm_calls["n"] == 0
    assert spawn["called"] is False
    final = await store.get_execution(row["execution_id"])
    assert final is not None
    assert final["consumption_attempted"] is True
    assert final["worker_claimed"] is False
    assert final["adapter_state"] == "PREPARED"
    # An ambiguous durable claim still fails closed without consuming again.
    with pytest.raises(NightShiftContractError, match="OBO_CONSUMPTION_AMBIGUOUS"):
        await adapter.execute(
            execution_id=row["execution_id"],
            budget_seconds=5,
            worktree="/tmp",
            agent="general",
            message="hello",
        )
    assert consume_calls["n"] == 0


async def test_second_obo_consume_never_after_terminal(
    night_database, monkeypatch
):
    """Crash/uncertainty after a completed run never invokes OBO consume
    a second time."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    consume_calls = {"n": 0}

    def counting_consume(grant_bytes: bytes) -> None:
        consume_calls["n"] += 1

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        _run_ok,
    )
    adapter = NightShiftAdapter(store, consume_grant=counting_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "EXECUTION_COMPLETED"
    assert consume_calls["n"] == 1
    with pytest.raises(NightShiftContractError, match="GRANT_ALREADY_CONSUMED"):
        await adapter.execute(
            execution_id=row["execution_id"],
            budget_seconds=5,
            worktree="/tmp",
            agent="general",
            message="hello",
        )
    assert consume_calls["n"] == 1


async def test_reentry_after_sealed_receipt_fails_closed(night_database, monkeypatch):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )
    monkeypatch.setattr("services.night_shift.adapter.run_opencode", _run_ok)
    await NightShiftAdapter(store, consume_grant=_ok_consume).execute(
        execution_id=row["execution_id"], budget_seconds=5,
        worktree="/tmp", agent="general", message="hello",
    )
    with pytest.raises(NightShiftContractError, match="GRANT_ALREADY_CONSUMED"):
        await adapter.execute(
            execution_id=row["execution_id"],
            budget_seconds=5,
            worktree="/tmp",
            agent="general",
            message="hello",
        )


async def test_nonzero_exit_maps_to_infrastructure_failure(
    night_database, monkeypatch
):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )

    async def fake_run_opencode(**kwargs):
        return SimpleNamespace(
            exit_code=2,
            stdout="",
            stderr="bad",
            timed_out=False,
            binary_path="/home/miko/.opencode/bin/opencode",
            binary_sha256="x" * 64,
        )

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )
    adapter = NightShiftAdapter(store, consume_grant=_ok_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "FAILED_INFRASTRUCTURE"


async def test_timeout_maps_to_budget_exhausted(night_database, monkeypatch):
    store = NightShiftStore(night_database)
    adapter = NightShiftAdapter(store)
    row = await adapter.admit(
        grant_bytes=_grant_bytes(),
        external_work_unit_ref="repo://example",
        external_work_unit_revision="rev-1",
    )

    async def fake_run_opencode(**kwargs):
        return SimpleNamespace(
            exit_code=124,
            stdout="",
            stderr="",
            timed_out=True,
            binary_path="/home/miko/.opencode/bin/opencode",
            binary_sha256="x" * 64,
        )

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )
    adapter = NightShiftAdapter(store, consume_grant=_ok_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "BUDGET_EXHAUSTED"


async def test_obo_consume_failure_never_spawns(night_database, monkeypatch):
    """OBO consume failure/ambiguity never reaches CONSUMPTION_CONFIRMED,
    never claims a worker, never spawns — fail closed terminally with
    consumption_attempted durably true."""
    store = NightShiftStore(night_database)
    row = await _admit(store)

    spawn_called = {"called": False}

    async def fake_run_opencode(**kwargs):
        spawn_called["called"] = True
        raise AssertionError("must not spawn after OBO consume failure")

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        fake_run_opencode,
    )

    confirm_calls = {"n": 0}
    orig_confirm = store.mark_consumption_confirmed

    async def spy_confirm(execution_id: str):
        confirm_calls["n"] += 1
        return await orig_confirm(execution_id)

    monkeypatch.setattr(store, "mark_consumption_confirmed", spy_confirm)

    def broken_consume(grant_bytes: bytes) -> None:
        raise RuntimeError("consume boom")

    adapter = NightShiftAdapter(store, consume_grant=broken_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert spawn_called["called"] is False
    assert confirm_calls["n"] == 0  # never CONSUMPTION_CONFIRMED
    assert result["execution_status"] == "FAILED_INFRASTRUCTURE"
    assert "OBO_CONSUME_FAILED" in (result.get("error") or "")
    # Crash Window A marker must still be set: fail closed as attempted.
    final = await store.get_execution(row["execution_id"])
    assert final is not None
    assert final["consumption_attempted"] is True
    assert final["worker_claimed"] is False
    assert final["adapter_state"] == "RECEIPT_SEALED"


async def test_authority_violation_true_survives_sealed_receipt(
    night_database, monkeypatch
):
    """recorded authority_violation_detected=true → sealed receipt true."""
    store = NightShiftStore(night_database)
    row = await _admit(store)
    recorded = await store.record_authority_violation(row["execution_id"])
    assert recorded["authority_violation_detected"] is True

    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        _run_ok,
    )
    adapter = NightShiftAdapter(store, consume_grant=_ok_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "EXECUTION_COMPLETED"
    assert result["receipt"]["authority_violation_detected"] is True
    stored = await store.get_receipt(row["execution_id"])
    assert stored is not None
    assert stored["receipt"]["authority_violation_detected"] is True
    # The in-memory receipt IS the canonical sealed receipt bytes.
    assert stored["receipt"] == result["receipt"]


async def test_authority_violation_true_survives_failed_terminalization(
    night_database, monkeypatch
):
    """A true observation is never downgraded by the failure path."""
    store = NightShiftStore(night_database)
    row = await _admit(store)
    await store.record_authority_violation(row["execution_id"])

    def broken_consume(grant_bytes: bytes) -> None:
        raise RuntimeError("consume boom")

    adapter = NightShiftAdapter(store, consume_grant=broken_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["execution_status"] == "FAILED_INFRASTRUCTURE"
    assert result["receipt"]["authority_violation_detected"] is True
    stored = await store.get_receipt(row["execution_id"])
    assert stored is not None
    assert stored["receipt"]["authority_violation_detected"] is True


async def test_receipt_authority_violation_defaults_false(
    night_database, monkeypatch
):
    store = NightShiftStore(night_database)
    row = await _admit(store)
    monkeypatch.setattr(
        "services.night_shift.adapter.run_opencode",
        _run_ok,
    )
    adapter = NightShiftAdapter(store, consume_grant=_ok_consume)
    result = await adapter.execute(
        execution_id=row["execution_id"],
        budget_seconds=5,
        worktree="/tmp",
        agent="general",
        message="hello",
    )
    assert result["receipt"]["authority_violation_detected"] is False
